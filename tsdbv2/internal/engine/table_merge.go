package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"

// 本文件管理单分区合并（触发与提交；流式归并见 part_merge_cursor.go / part_merge_rows.go）。
//
// 触发条件与限制：
//   - 仅在刷盘提交后检查本次新增的分区：当某分区生效 part 数 > MaxParts（默认 32）时，
//     将该分区全部生效 part 流式重写为 1 个新 part（绕过前台查询帧缓存）。
//   - 普通 Flush() 和 close() 不会强制合并到终态。
//
// 资源安全不变量：
//   - 合并全程持有快照引用 snap，防止并发 Expire 在归并读取中途退休旧 part。
//   - 合并提交后旧 part 仅置 unlinked=true，直到最后一个引用它的旧查询快照退出才物理退休。

func (tbl *Table) mergeIfNeeded(pid uint64) error {
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	return tbl.mergeIfNeededLocked(pid)
}

// mergeIfNeededLocked 在持有 mergeMu 时检查并执行单分区合并。
func (tbl *Table) mergeIfNeededLocked(pid uint64) error {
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

// mergeParts 按新到旧顺序把同分区多个 part 流式重写为 1 个新 part；同时间戳保留较新 part 的值。
// 哪怕只有一条高密度序列，也会按有界行组（qvp.MergeGroupRows）流式输出。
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
		// 合并前过期线已覆盖整个分区：直接在一条 MANIFEST 记录里退休全部旧 part，不生成空 part。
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
