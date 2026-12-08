package engine

import (
	"cmp"
	"slices"
)

// memSeries 是一张内存表的序列索引。首个 ID 起的连续序列按切片访问，
// 带空洞的 ID 用稀疏表，所占空间取决于实际出现的序列数。
type memSeries struct {
	base   uint32
	dense  []*seriesBuf
	sparse map[uint32]*seriesBuf
	chunks [][]seriesSlot // allocated in first-touch order
	spare  []seriesSlot
}

func (x *memSeries) get(id uint32) *seriesBuf {
	if offset := uint64(id) - uint64(x.base); offset < uint64(len(x.dense)) {
		return x.dense[offset]
	}
	return x.sparse[id]
}

func (x *memSeries) add(b *seriesBuf) {
	if len(x.dense) == 0 {
		x.base = b.id
	}
	if uint64(b.id) == uint64(x.base)+uint64(len(x.dense)) {
		if b.m != nil && b.m.writeChunkSlots > 0 {
			x.dense = appendBudgeted(x.dense, b)
		} else {
			x.dense = append(x.dense, b)
		}
		return
	}
	if x.sparse == nil {
		x.sparse = make(map[uint32]*seriesBuf)
	}
	x.sparse[b.id] = b
}

func (x *memSeries) sorted() []*seriesBuf {
	if len(x.sparse) == 0 {
		return x.dense
	}
	all := make([]*seriesBuf, 0, len(x.dense)+len(x.sparse))
	for b := range x.buffers {
		all = append(all, b)
	}
	compare := func(a, b *seriesBuf) int { return cmp.Compare(a.id, b.id) }
	if !slices.IsSortedFunc(all, compare) {
		slices.SortFunc(all, compare)
	}
	return all
}

// Scan initialized slots in allocation order without looking up their IDs.
func (x *memSeries) buffers(yield func(*seriesBuf) bool) {
	for i, slots := range x.chunks {
		if i == len(x.chunks)-1 {
			slots = slots[:len(slots)-len(x.spare)]
		}
		for j := range slots {
			if !yield(&slots[j].buf) {
				return
			}
		}
	}
}

// seriesSlot 一起存放序列状态和头四行，短序列无需另分配行数组。
// 槽位按块分配，地址在内存表生存期间保持稳定，长序列扩容时也一样。
type seriesSlot struct {
	buf  seriesBuf
	seed [seriesSeedRows]row
}

const seriesSeedRows = 4
const seriesChunkSlots = 128

func (x *memSeries) alloc(m *memtable, s *series) *seriesBuf {
	if len(x.spare) == 0 {
		n := min(len(x.dense)+len(x.sparse)+1, seriesChunkSlots)
		if m.writeChunkSlots > 0 {
			n = min(n, m.writeChunkSlots)
		}
		x.spare = make([]seriesSlot, n)
		if m.writeChunkSlots > 0 {
			m.writeAlloc += int64(n) * bufferSlotBytes
			x.chunks = appendBudgeted(x.chunks, x.spare)
		} else {
			x.chunks = append(x.chunks, x.spare)
		}
	}
	slot := &x.spare[0]
	x.spare = x.spare[1:]
	slot.buf = seriesBuf{id: s.id, s: s, m: m, wrows: slot.seed[:0]}
	return &slot.buf
}
