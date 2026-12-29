package memtable

import "unsafe"

// 本文件负责单张内存表在启用 WriteBufferBytes 时的容量结算与等比扩容。
// Settle 在每个接入块写完后由表写线程调用：计算当前表占用的全部可计费内存，
// 返回相对上次结算的增量 delta（由 engine 侧从接入块预留额度中划转过来）。
const (
	SlotBytes      = int64(unsafe.Sizeof(Buffer{}) + unsafe.Sizeof(Row{}))
	SmallBytes     = int64(unsafe.Sizeof([SmallRows]Row{}) + unsafe.Sizeof(multiRows{}))
	orderBytes     = int64(unsafe.Sizeof(runState{}))
	indexPageBytes = int64(unsafe.Sizeof([indexPageSlots]*Buffer{}))
	// 显式按 2 倍扩容的切片在翻倍期间（含旧读者仍引用的旧底层数组）最多保留不到 4 倍单元素开销。
	bufferChunkBytes   = 4 * int64(unsafe.Sizeof([]Buffer(nil)))
	bufferRunBytes     = 4 * int64(unsafe.Sizeof(int32(0)))
	bufferTouchedBytes = 2 * int64(unsafe.Sizeof((*Buffer)(nil)))
	// 首个成员只占页目录项，第二个成员分配的指针数组也在单序列预留内。
	bufferSparseBytes = int64(96)
	// 溢出 Row 切片按 8+16+...+C 翻倍扩容时，累计容量占 16*(2*C-8) 字节；
	// 溢出小数组的首行多收 128B，后续每行收 64B 即可覆盖旧读者仍可触达的全部旧数组。
	rowBytes            = int64(unsafe.Sizeof(Row{}))
	bufferOverflowBytes = 4 * rowBytes
	// 一行要么新建槽，要么扩展旧槽。后者最坏同时首次乱序和扩容。
	ReservationPerRow = bufferTouchedBytes + max(SlotBytes+bufferSparseBytes+bufferChunkBytes, orderBytes+bufferRunBytes+max(SmallBytes, 2*bufferOverflowBytes))
	TextHeaderBytes   = int64(unsafe.Sizeof(""))
)

func (m *Table) Settle() int64 {
	charge := m.writeAlloc + m.overflowReserved +
		m.bufs.pageBytes +
		int64(len(m.bufs.chunks))*bufferChunkBytes +
		int64(cap(m.pubTouched))*int64(unsafe.Sizeof((*Buffer)(nil)))
	delta := charge - m.writeBytes
	m.writeBytes = charge
	return delta
}

// appendBudgeted 在所有受 WriteBufferBytes 约束的切片上采用固定 2 倍扩容策略，
// 避免依赖 Go 运行时 growslice 启发式导致实际内存超出预算公式。
func appendBudgeted[T any](items []T, v T) []T {
	if len(items) == cap(items) {
		next := make([]T, len(items), max(1, 2*cap(items)))
		copy(next, items)
		items = next
	}
	return append(items, v)
}

func (m *Table) growRows(old, next int) {
	if m.writeChunkSlots > 0 {
		m.overflowAllocated += int64(next) * rowBytes
	}
	// 小数组整块计费。更大数组只记当前容量，旧读者保活另由 Settle 的上界覆盖。
	if old <= SmallRows {
		old = 0
	}
	m.overflowCapacity += int64(next-old) * int64(unsafe.Sizeof(Row{}))
}

// GrowthHint 返回候选数组各翻倍一次的增长量，仅供写线程筛选。
func (m *Table) GrowthHint() int64 { return m.growthBytes }

// CountGrowth 在追加前按接入顺序计数。仅在本线第一次跨过剩余容量
// 时返回必需的翻倍增量。计数于发布时清空，或随旧表一起封存。
func (m *Table) CountGrowth(s *Series) int64 {
	slot := s.cur.Load()
	if slot == nil || slot.multi.m != m {
		slot = m.bufs.get(s.ID)
	}
	if slot == nil || slot.multi == nil {
		return 0
	}
	b := slot.multi
	if cap(b.wrows) <= SmallRows {
		return 0
	}
	b.probed++
	if int(b.probed) != cap(b.wrows)-len(b.wrows)+1 {
		return 0
	}
	return int64(cap(b.wrows)) * rowBytes
}

// SealBudget 在最后一次 Settle 后、仍持有活动代引用时调用。
// 封存后不再扩容。保留历次实际分配的全部数组，包括旧快照可达的
// 前缀，只返还为下一次翻倍提前收取但未使用的额度。
func (m *Table) SealBudget() int64 {
	refund := m.overflowReserved - m.overflowAllocated
	m.overflowReserved = m.overflowAllocated
	m.writeBytes -= refund
	return refund
}

// CapacityBytes 是表内结构容量估计，供写线程在封表时观测。包含未填满的块，
// 稀疏页目录用预算估值。排除旧快照、字符串正文、接入工作区和分配器开销。
func (m *Table) CapacityBytes() int64 {
	return m.slotCapacity + m.smallCapacity + m.overflowCapacity + m.orderCapacity +
		int64(cap(m.pubTouched))*int64(unsafe.Sizeof((*Buffer)(nil))) +
		int64(cap(m.bufs.chunks))*int64(unsafe.Sizeof([]Buffer(nil))) +
		m.bufs.pageBytes + m.TextCapacityBytes()
}
