package engine

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

// 本文件管理查询快照 snapshot 的引用计数与原子切换：
//   - view.mu 只保护 snapshot 指针切换与 refs++，持锁时间极短，不阻塞并发查询。
//   - 最后一个读者调 release 使 refs 归零时，才在锁外归还旧 part（可能触发物理删除）和受预算管理的内存表额度。
//   - 刷盘/合并/过期都通过 swap 复制出新切片，绝不原地修改旧快照正在使用的 slice。

// tableView 持有当前查询快照。
type tableView struct {
	mu      sync.Mutex
	current atomic.Pointer[snapshot]
}

// snapshot 固定查询可用的内存表、数据区和过期边界。
// 活动内存表允许继续发布，读者取得行前缀后可以无锁读取该范围。
type snapshot struct {
	active       *tableBuffer
	sealed       []*tableBuffer // newest first, still being flushed
	parts        []*part        // partition ascending, then newest first
	maxPartTs    int64          // latest timestamp in any committed extent
	expireBefore int64          // inclusive lower bound for this reader
	commitGen    uint64         // generation of the committed rows used by QueryLatest
	refs         atomic.Int32
}

func removeMemtable(sealed []*tableBuffer, m *tableBuffer) []*tableBuffer {
	out := make([]*tableBuffer, 0, len(sealed))
	for _, s := range sealed {
		if s != m {
			out = append(out, s)
		}
	}
	return out
}

func insertParts(parts []*part, added []*part) []*part {
	if len(added) == 0 {
		return parts
	}
	// 旧快照还可能被查询持有。一次按目标大小分配，排序只修改新切片。
	out := make([]*part, len(parts)+len(added))
	copy(out, parts)
	copy(out[len(parts):], added)
	sortParts(out)
	return out
}

// sortParts orders parts by partition, newest first inside a partition.
func sortParts(parts []*part) {
	slices.SortFunc(parts, func(a, b *part) int {
		if a.pid != b.pid {
			return cmp.Compare(a.pid, b.pid)
		}
		return cmp.Compare(b.id, a.id)
	})
}

// swap 发布新视图并释放表对旧视图的引用。旧读者持有的引用仍有效。
func (tbl *Table) swap(update func(*snapshot)) {
	tbl.view.mu.Lock()
	old := tbl.view.current.Load()
	next := &snapshot{active: old.active, sealed: old.sealed, parts: old.parts,
		expireBefore: old.expireBefore, commitGen: old.commitGen}
	update(next)
	tbl.installSnapshot(next)
	tbl.view.mu.Unlock()
	tbl.release(old)
}

// installSnapshot 为新视图取得所含资源的引用，然后登记为当前视图。
// 只在打开阶段或持有 view.mu 时调用。
func (tbl *Table) installSnapshot(next *snapshot) {
	next.refs.Store(1)
	if tbl.write.budget != nil {
		if next.active != nil {
			next.active.Retain()
		}
		for _, m := range next.sealed {
			m.Retain()
		}
	}
	for _, p := range next.parts {
		p.refs.Add(1)
		next.maxPartTs = max(next.maxPartTs, p.maxTs)
	}
	tbl.view.current.Store(next)
}

func (tbl *Table) acquire() *snapshot {
	tbl.view.mu.Lock()
	s := tbl.view.current.Load()
	s.refs.Add(1)
	tbl.view.mu.Unlock()
	return s
}

// release 释放一份查询视图引用。最后一份引用释放时，
// 视图才放下它持有的磁盘数据区和受预算管理的内存表。
func (tbl *Table) release(s *snapshot) {
	if s.refs.Add(-1) != 0 {
		return
	}
	for _, p := range s.parts {
		p.release()
	}
	if tbl.write.budget != nil {
		tbl.releaseWriteMemtable(s.active)
		for _, m := range s.sealed {
			tbl.releaseWriteMemtable(m)
		}
	}
}
