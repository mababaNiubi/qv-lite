package memtable

import "unsafe"

// 本文件负责单张内存表在启用 WriteBufferBytes 时的容量结算与等比扩容。
// Settle 在每个接入块写完后由表写线程调用：计算当前表占用的全部可计费内存，
// 返回相对上次结算的增量 delta（由 engine 侧从接入块预留额度中划转过来）。
const (
	SlotBytes      = int64(unsafe.Sizeof(seriesSlot{}))
	indexPageBytes = int64(unsafe.Sizeof([indexPageSlots]*Buffer{}))
	// 显式按 2 倍扩容的切片在翻倍期间（含旧读者仍引用的旧底层数组）最多保留不到 4 倍单元素开销。
	bufferDenseBytes   = 4 * int64(unsafe.Sizeof((*Buffer)(nil)))
	bufferChunkBytes   = 4 * int64(unsafe.Sizeof([]seriesSlot(nil)))
	bufferRunBytes     = 4 * int64(unsafe.Sizeof(int32(0)))
	bufferTouchedBytes = 2 * int64(unsafe.Sizeof((*Buffer)(nil)))
	// 首个成员只占页目录项，第二个成员分配的指针数组也在单序列预留内。
	bufferSparseBytes = int64(96)
	// 溢出 Row 切片按 8+16+...+C 翻倍扩容时，累计容量占 16*(2*C-8) 字节；
	// 溢出内联种子的首行多收 128B，后续每行收 64B 即可覆盖旧读者仍可触达的全部旧数组。
	bufferOverflowBytes = 4 * int64(unsafe.Sizeof(Row{}))
	ReservationPerRow   = SlotBytes + bufferSparseBytes +
		bufferChunkBytes + bufferRunBytes + bufferTouchedBytes + 2*bufferOverflowBytes
	TextHeaderBytes = int64(unsafe.Sizeof(""))
)

func (m *Table) Settle() int64 {
	charge := m.writeAlloc +
		int64(len(m.bufs.dense))*bufferDenseBytes +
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
