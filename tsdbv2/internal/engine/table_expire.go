package engine

import (
	"cmp"
	"slices"
)

// Expire 单调推进过期下界 expireBefore（ts < t 的行不可见，ts == t 仍保留），
// 并直接退休整个分区都落在 t 之前的 part。跨过 t 的分区只改查询/刷盘过滤边界，等后续合并再物理清除。
// 即使此刻没有任何 part 被删除，新的 expireBefore 也会持久化进 MANIFEST，防止重启回放旧日志时过期点重新可见。
func (tbl *Table) Expire(t int64) (int, error) {
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	if err := tbl.errClosed(); err != nil {
		return 0, err
	}
	if err := tbl.err(); err != nil {
		return 0, err
	}
	snap := tbl.view.current.Load()
	if t <= snap.expireBefore {
		return 0, nil
	}
	// Parts are sorted by partition. Comparing partition numbers also
	// avoids overflowing the end timestamp of the last possible partition.
	firstKept := partitionOf(t, tbl.opts.PartitionInterval)
	n, _ := slices.BinarySearchFunc(snap.parts, firstKept, func(p *part, pid uint64) int { return cmp.Compare(p.pid, pid) })
	retired := snap.parts[:n]
	rec := &manRecord{watermark: tbl.man.currentWatermark(), expireBefore: t}
	for _, p := range retired {
		rec.removes = append(rec.removes, partRef{ID: p.id, Partition: p.pid})
	}
	if err := tbl.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		for _, p := range retired {
			p.unlinked.Store(true)
		}
		if n > 0 {
			s.parts = slices.Clone(s.parts[n:])
		}
		s.expireBefore = t
		s.commitGen++
	}); err != nil {
		tbl.fail(err)
		return 0, err
	}
	return n, nil
}
