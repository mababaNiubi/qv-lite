package engine

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

// 本文件实现查询快照 snapshot 的引用计数与原子视图切换。
//
// 生命周期与不变量：
//   - installSnapshot 赋予新视图 refs=1（归表本身持有），并为其中每个 part 和受预算内存表加引用。
//   - 查询通过 acquire() 拿 refs++，完成后调 release() 归还；view.mu 只保护指针切换与 refs++，耗时极短。
//   - 刷盘/合并/过期通过 swap 复制新切片并换下旧快照；只有最后一份引用退出（refs==0）时，
//     才在锁外释放旧 part（触发归档 Retire）及受预算管理的内存表额度。
//   - 绝不原地修改旧快照正在使用的 sealed / parts 切片。

// tableView 持有当前对外可见的查询快照。
type tableView struct {
	mu      sync.Mutex
	current atomic.Pointer[snapshot]
}

// snapshot 固定某次提交后的读视图边界。
// 活动内存表允许写线程继续 Publish，读者取得已发布前缀后即可无锁读取。
type snapshot struct {
	active       *tableBuffer
	sealed       []*tableBuffer // 新 → 旧，仍在等待或正在刷盘
	parts        []*part        // 分区号升序，同分区内 part.id 降序（最新在前）
	maxPartTs    int64          // 已提交 part 中的最大时间戳（供 QueryLatest 快速短路）
	expireBefore int64          // 包含下界（ts < expireBefore 不可见）
	commitGen    uint64         // 已提交数据代次，用于校验 QueryLatest 的 committedCache
	refs         atomic.Int32
}

// -----------------------------------------------------------------------------
// 视图安装、获取、切换与回收
// -----------------------------------------------------------------------------

// installSnapshot 为新快照取得所有包含资源的引用后发布为当前视图（仅在打开恢复阶段或持有 view.mu 时调用）。
func (tbl *Table) installSnapshot(next *snapshot) {
	next.refs.Store(1)
	tbl.trackView(next, 1)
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

// swap 复制旧视图、应用 update 生成新视图并切换，随后释放表本身对旧视图的引用（旧读者仍安全持有各自引用）。
func (tbl *Table) swap(update func(*snapshot)) {
	tbl.view.mu.Lock()
	old := tbl.view.current.Load()
	next := &snapshot{
		active: old.active, sealed: old.sealed, parts: old.parts,
		expireBefore: old.expireBefore, commitGen: old.commitGen,
	}
	update(next)
	tbl.installSnapshot(next)
	tbl.view.mu.Unlock()
	tbl.release(old)
}

// release 释放一份快照引用；仅当最后一个持有者退出（refs 归零）时才释放底层 part 和受预算内存表。
func (tbl *Table) release(s *snapshot) {
	if s.refs.Add(-1) != 0 {
		return
	}
	tbl.trackView(s, -1)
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

// -----------------------------------------------------------------------------
// 切片拷贝更新辅助（绝不原地改旧快照切片）
// -----------------------------------------------------------------------------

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
	// 旧快照可能正被并发查询读取，一次分配目标容量并仅在新切片上排序。
	out := make([]*part, len(parts)+len(added))
	copy(out, parts)
	copy(out[len(parts):], added)
	sortParts(out)
	return out
}

// sortParts 按分区号升序排列；同分区内按逻辑顺序号 seq 降序、再按 part.id 降序（最新在前）。
func sortParts(parts []*part) {
	slices.SortFunc(parts, func(a, b *part) int {
		if a.pid != b.pid {
			return cmp.Compare(a.pid, b.pid)
		}
		if a.seq != b.seq {
			return cmp.Compare(b.seq, a.seq)
		}
		return cmp.Compare(b.id, a.id)
	})
}
