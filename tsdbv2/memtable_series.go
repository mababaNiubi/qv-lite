package tsdbv2

import (
	"cmp"
	"slices"
)

// Consecutive IDs from the first touched series use the same slice for
// lookup and flush. Other IDs need only a map entry until flush sorts them.
// Space depends on the number of series touched, including for sparse IDs.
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
		x.dense = append(x.dense, b)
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

// A short series gets its buffer and first four rows together. Allocate
// consecutive slots in small chunks as series arrive. Their addresses stay
// stable for both readers and the worker, including when a series grows.
type seriesSlot struct {
	buf  seriesBuf
	seed [4]row
}

func (x *memSeries) alloc(m *memtable, s *series) *seriesBuf {
	if len(x.spare) == 0 {
		x.spare = make([]seriesSlot, min(len(x.dense)+len(x.sparse)+1, 128))
		x.chunks = append(x.chunks, x.spare)
	}
	slot := &x.spare[0]
	x.spare = x.spare[1:]
	slot.buf = seriesBuf{id: s.id, s: s, m: m, wrows: slot.seed[:0]}
	return &slot.buf
}
