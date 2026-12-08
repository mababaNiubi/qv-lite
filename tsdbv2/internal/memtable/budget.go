package memtable

import "unsafe"

const (
	SlotBytes      = int64(unsafe.Sizeof(seriesSlot{}))
	indexPageBytes = int64(unsafe.Sizeof([indexPageSlots]*Buffer{}))
	// Explicitly doubled slices can retain fewer than four elements of
	// storage per entry across growth, including an old backing array.
	bufferDenseBytes   = 4 * int64(unsafe.Sizeof((*Buffer)(nil)))
	bufferChunkBytes   = 4 * int64(unsafe.Sizeof([]seriesSlot(nil)))
	bufferRunBytes     = 4 * int64(unsafe.Sizeof(int32(0)))
	bufferTouchedBytes = 2 * int64(unsafe.Sizeof((*Buffer)(nil)))
	// 首个成员只占页目录项，第二个成员分配的指针数组也在单序列预留内。
	bufferSparseBytes = int64(96)
	// At an overflow-Row growth boundary, the cumulative capacities
	// 8+16+...+C occupy 16*(2*C-8) bytes. The first Row outside the
	// seed reserves 128 B, and 64 B for each additional Row covers
	// that geometric sum, including arrays still reachable by readers.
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

// Grow with a fixed policy wherever the write budget depends on capacity.
func appendBudgeted[T any](items []T, v T) []T {
	if len(items) == cap(items) {
		next := make([]T, len(items), max(1, 2*cap(items)))
		copy(next, items)
		items = next
	}
	return append(items, v)
}
