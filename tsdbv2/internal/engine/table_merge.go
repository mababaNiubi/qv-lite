package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"

// 本文件管理单分区合并。V2 的合并策略非常朴素，只有一个触发条件：
//   - 每次刷盘提交后检查碰到的分区，仅当某分区生效 part 数 > MaxParts（默认 32）时，
//     把该分区的全部生效 part 流式重写为 1 个新 part（绕过查询帧缓存）。
//   - 普通 Flush() 和 close() 不会强制合并到终态。
//
// 合并期间一直持有快照引用 snap，防止并发 Expire 在归并读取中途退休旧 part；
// 旧 part 在快照切换后仅标记 unlinked=true，等最后一个旧读者退出后才真正从归档删除。

// mergeIfNeededLocked 在持有 mergeMu 时检查并执行单分区合并。
func (tbl *Table) mergeIfNeededLocked(pid uint64) error {
	// 持有快照引用直到合并结果生效，避免中途并发 Expire 把正在读的旧 part 删掉。
	snap := tbl.acquire()
	var parts []*part
	for _, p := range snap.parts {
		if p.pid == pid {
			parts = append(parts, p)
		}
	}
	if len(parts) <= tbl.opts.MaxParts {
		tbl.release(snap)
		return nil
	}
	merged, written, err := tbl.mergeParts(pid, parts, snap.expireBefore)
	if err != nil {
		tbl.release(snap)
		return err
	}
	old := make(map[*part]bool, len(parts))
	for _, p := range parts {
		old[p] = true
	}
	rec := &manRecord{watermark: tbl.man.currentWatermark()}
	for _, p := range parts {
		rec.removes = append(rec.removes, partRef{ID: p.id, Partition: p.pid})
	}
	if merged != nil {
		rec.adds = append(rec.adds, partRef{ID: merged.id, Partition: merged.pid})
	}
	if err := tbl.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		out := make([]*part, 0, len(s.parts))
		for _, p := range s.parts {
			if old[p] {
				p.unlinked.Store(true)
			} else {
				out = append(out, p)
			}
		}
		if merged != nil {
			out = append(out, merged)
			sortParts(out)
		}
		s.parts = out
	}); err != nil {
		tbl.release(snap)
		return err
	}
	tbl.release(snap)
	tbl.addStat(func(s *Stats) { s.Merges++; s.MergeBytes += written })
	return nil
}

// mergeParts rewrites parts, newest first, into one new part. Rows are
// streamed from bounded groups, including for a single dense series.
// A timestamp present in several parts keeps the value from the newest.
func (tbl *Table) mergeParts(pid uint64, parts []*part, cutoff int64) (*part, int64, error) {
	pool := tbl.parts.compressionPool()
	if pool != nil {
		defer pool.close()
	}
	w := tbl.parts.newWriter(pid, pool)
	defer w.abort()
	w.merged, w.groupRows = true, qvp.MergeGroupRows
	if err := mergeRows(w, parts, cutoff); err != nil {
		return nil, 0, err
	}
	if w.rows == 0 && w.g.Rows() == 0 {
		// The cutoff advanced within this partition before the merge. All
		// inputs can retire in one record without creating an empty part.
		return nil, 0, nil
	}
	if err := w.finish(); err != nil {
		return nil, 0, err
	}
	merged, err := w.seal()
	if err != nil {
		return nil, 0, err
	}
	return merged, w.pos + archiveHeaderSize, nil
}

func (tbl *Table) mergeIfNeeded(pid uint64) error {
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	return tbl.mergeIfNeededLocked(pid)
}
