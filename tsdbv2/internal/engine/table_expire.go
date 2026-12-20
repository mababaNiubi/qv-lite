package engine

import (
	"cmp"
	"slices"
)

// Expire 单调推进过期下界 expireBefore（ts < t 的行不可见，ts == t 保留），
// 并退休整个分区都落在 t 之前的 part。横跨 t 的分区先靠查询/刷盘过滤，待后续合并物理清除。
// 即使本次没有任何 part 被退休，也会把新的 expireBefore 持久化进 MANIFEST，
// 防止重启回放旧 WAL 记录时已过期的数据重新可见。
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
	// snap.parts 按分区号升序排列；直接比较分区号也能避免最大分区结束时间戳计算溢出 int64。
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
