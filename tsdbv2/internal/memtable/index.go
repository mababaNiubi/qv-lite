package memtable

import "slices"

const indexPageSlots = 8

type seriesPage struct {
	single *Buffer
	slots  *[indexPageSlots]*Buffer
}

// memSeries 是一张内存表的序列索引。首段连续 ID 按切片访问，其余按 ID 分页。
// 只有一个成员的页直接引用该缓冲区，第二个成员到达时才分配八个指针槽。
type memSeries struct {
	lastID       uint32
	unorderedIDs bool
	base         uint32
	dense        []*Buffer
	pages        map[uint32]seriesPage
	pagedSeries  int
	pageBytes    int64
	chunks       [][]seriesSlot // 按首次登记序列的顺序分配
	spare        []seriesSlot
}

func (x *memSeries) get(id uint32) *Buffer {
	if offset := uint64(id) - uint64(x.base); offset < uint64(len(x.dense)) {
		return x.dense[offset]
	}
	if x.pages == nil {
		return nil
	}
	p := x.pages[id/indexPageSlots]
	if p.slots != nil {
		return p.slots[id%indexPageSlots]
	}
	if p.single != nil && p.single.id == id {
		return p.single
	}
	return nil
}

// add 登记已分配的槽。同一序列后续写入会沿用这个槽。
func (x *memSeries) add(b *Buffer) {
	if !x.unorderedIDs {
		x.unorderedIDs = b.id < x.lastID
		x.lastID = b.id
	}
	if len(x.dense) == 0 {
		x.base = b.id
	}
	if uint64(b.id) == uint64(x.base)+uint64(len(x.dense)) {
		if b.m.writeChunkSlots > 0 {
			x.dense = appendBudgeted(x.dense, b)
		} else {
			x.dense = append(x.dense, b)
		}
		return
	}
	x.pagedSeries++
	key := b.id / indexPageSlots
	p := x.pages[key]
	if p.slots != nil {
		p.slots[b.id%indexPageSlots] = b
		return
	}
	if p.single == nil {
		if x.pages == nil {
			x.pages = make(map[uint32]seriesPage)
		}
		x.pages[key] = seriesPage{single: b}
		x.pageBytes += bufferSparseBytes
		return
	}
	slots := new([indexPageSlots]*Buffer)
	slots[p.single.id%indexPageSlots] = p.single
	slots[b.id%indexPageSlots] = b
	x.pages[key] = seriesPage{slots: slots}
	x.pageBytes += indexPageBytes
}

// sorted 为刷出按 ID 输出槽位。升序登记时沿原分配顺序遍历；否则只排序页号，
// 页内按下标遍历。连续首段的 ID 都已在切片中，可整体插入结果。
func (x *memSeries) sorted() []*Buffer {
	if x.pagedSeries == 0 {
		return x.dense
	}
	out := make([]*Buffer, 0, len(x.dense)+x.pagedSeries)
	if !x.unorderedIDs {
		for b := range x.buffers {
			out = append(out, b)
		}
		return out
	}
	keys := make([]uint32, 0, len(x.pages))
	for key := range x.pages {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	dense := x.dense
	appendBuffer := func(b *Buffer) {
		if len(dense) != 0 && b.id > x.base {
			out = append(out, dense...)
			dense = nil
		}
		out = append(out, b)
	}
	for _, key := range keys {
		p := x.pages[key]
		if p.slots == nil {
			appendBuffer(p.single)
			continue
		}
		for _, b := range p.slots {
			if b != nil {
				appendBuffer(b)
			}
		}
	}
	return append(out, dense...)
}

// buffers 按分配顺序访问已初始化的槽，供升序刷出及解除写缓存的引用使用。
func (x *memSeries) buffers(yield func(*Buffer) bool) {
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
	buf  Buffer
	seed [InlineRows]Row
}

const InlineRows = 4
const ChunkSlots = 128

func (x *memSeries) alloc(m *Table, s *Series) *Buffer {
	if len(x.spare) == 0 {
		n := min(len(x.dense)+x.pagedSeries+1, ChunkSlots)
		if m.writeChunkSlots > 0 {
			n = min(n, m.writeChunkSlots)
		}
		x.spare = make([]seriesSlot, n)
		if m.writeChunkSlots > 0 {
			m.writeAlloc += int64(n) * SlotBytes
			x.chunks = appendBudgeted(x.chunks, x.spare)
		} else {
			x.chunks = append(x.chunks, x.spare)
		}
	}
	slot := &x.spare[0]
	x.spare = x.spare[1:]
	slot.buf = Buffer{id: s.ID, s: s, m: m, wrows: slot.seed[:0]}
	return &slot.buf
}
