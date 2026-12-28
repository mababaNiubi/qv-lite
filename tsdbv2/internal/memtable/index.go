package memtable

import (
	"math/bits"
	"slices"
)

const indexPageSlots = 8

type seriesPage struct {
	single *Buffer
	slots  *[indexPageSlots]*Buffer
}

// memSeries 是一张内存表的序列索引。首段连续 ID 按块定位，其余按 ID 分页。
// 只有一个成员的页直接引用该缓冲区，第二个成员到达时才分配八个指针槽。
type memSeries struct {
	lastID                          uint32
	unorderedIDs                    bool
	base                            uint32
	dense                           int
	fullStart, fullIndex, chunkSize int
	pages                           map[uint32]seriesPage
	pagedSeries                     int
	pageBytes                       int64
	chunks                          [][]Buffer // 按首次登记序列的顺序分配
	spare                           []Buffer
	seeds                           [][1]Row
}

func (x *memSeries) get(id uint32) *Buffer {
	if offset := uint64(id) - uint64(x.base); offset < uint64(x.dense) {
		return x.at(int(offset))
	}
	if x.pages == nil {
		return nil
	}
	p := x.pages[id/indexPageSlots]
	if p.slots != nil {
		return p.slots[id%indexPageSlots]
	}
	if p.single != nil && p.single.s.ID == id {
		return p.single
	}
	return nil
}

// at 仅定位从首槽开始连续登记的 ID。分块先按 1、2、4 增长，
// 再按固定大小增长。预算限制下固定大小可以不是二次幂。
func (x *memSeries) at(i int) *Buffer {
	if i < x.fullStart {
		k := bits.Len(uint(i+1)) - 1
		return &x.chunks[k][i+1-(1<<k)]
	}
	i -= x.fullStart
	return &x.chunks[x.fullIndex+i/x.chunkSize][i%x.chunkSize]
}

// 首次出现缺口后固定前缀，随后即使补齐也使用分页路径。
func (x *memSeries) add(b *Buffer) {
	id := b.s.ID
	if !x.unorderedIDs {
		x.unorderedIDs = id < x.lastID
		x.lastID = id
	}
	if x.dense == 0 {
		x.base = id
	}
	if x.pagedSeries == 0 && uint64(id) == uint64(x.base)+uint64(x.dense) {
		x.dense++
		return
	}
	x.pagedSeries++
	key := id / indexPageSlots
	p := x.pages[key]
	if p.slots != nil {
		p.slots[id%indexPageSlots] = b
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
	slots[p.single.s.ID%indexPageSlots] = p.single
	slots[id%indexPageSlots] = b
	x.pages[key] = seriesPage{slots: slots}
	x.pageBytes += indexPageBytes
}

// sorted 对封存表按 SID 流式输出，只需为乱序页号分配临时空间。
// 分页成员不可能出现在连续前缀内部，首次越过前缀时将它整体输出。
func (x *memSeries) sorted(yield func(*Buffer) bool) {
	if !x.unorderedIDs {
		x.buffers(yield)
		return
	}
	keys := make([]uint32, 0, len(x.pages))
	for key := range x.pages {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	dense := 0
	emitDense := func() bool {
		for dense < x.dense {
			if !yield(x.at(dense)) {
				return false
			}
			dense++
		}
		return true
	}
	emit := func(b *Buffer) bool {
		if b.s.ID > x.base && dense < x.dense && !emitDense() {
			return false
		}
		return yield(b)
	}
	for _, key := range keys {
		p := x.pages[key]
		if p.slots == nil {
			if !emit(p.single) {
				return
			}
			continue
		}
		for _, b := range p.slots {
			if b != nil && !emit(b) {
				return
			}
		}
	}
	emitDense()
}

// buffers 按分配顺序访问已初始化的槽，供升序刷出及解除写缓存的引用使用。
func (x *memSeries) buffers(yield func(*Buffer) bool) {
	for i, slots := range x.chunks {
		if i == len(x.chunks)-1 {
			slots = slots[:len(slots)-len(x.spare)]
		}
		for j := range slots {
			if !yield(&slots[j]) {
				return
			}
		}
	}
}

// 槽和首行同步分块，首行独立分配以免 GC 扫描行数据。
// 槽位按块分配，地址在内存表生存期间保持稳定，长序列扩容时也一样。

// 第二行开始使用成块分配的连续小数组，第五行按原增长策略扩容。
const SmallRows = 4
const ChunkSlots = 128

func (x *memSeries) alloc(m *Table, s *Series) *Buffer {
	if len(x.spare) == 0 {
		if x.chunkSize == 0 {
			x.chunkSize = ChunkSlots
			if m.writeChunkSlots > 0 {
				x.chunkSize = min(x.chunkSize, m.writeChunkSlots)
			}
			x.fullIndex = bits.Len(uint(x.chunkSize - 1))
			x.fullStart = (1 << x.fullIndex) - 1
		}
		n := min(x.dense+x.pagedSeries+1, x.chunkSize)
		x.spare = make([]Buffer, n)
		x.seeds = make([][1]Row, n)
		m.slotCapacity += int64(n) * SlotBytes
		if m.writeChunkSlots > 0 {
			m.writeAlloc += int64(n) * SlotBytes
			x.chunks = appendBudgeted(x.chunks, x.spare)
		} else {
			x.chunks = append(x.chunks, x.spare)
		}
	}
	slot := &x.spare[0]
	x.spare = x.spare[1:]
	*slot = Buffer{s: s, first: &x.seeds[0]}
	x.seeds = x.seeds[1:]
	return slot
}

// promote 为多点序列一次分配一组小数组。三下标限制每条线的容量，防止串写。
// 旧块由其中仍在用的小数组持有，预算保守地计到表释放。
func (m *Table) promote(first Row) *multiRows {
	if len(m.spareRows) == 0 {
		n := min(m.promoted+1, ChunkSlots)
		if m.writeChunkSlots > 0 {
			n = min(n, m.writeChunkSlots)
			m.writeAlloc += int64(n) * SmallBytes
		}
		m.spareMulti = make([]multiRows, n)
		m.spareRows = make([]Row, n*SmallRows)
		m.smallCapacity += int64(n) * SmallBytes
	}
	rows := m.spareRows[:1:SmallRows]
	m.spareRows = m.spareRows[SmallRows:]
	m.promoted++
	rows[0] = first
	b := &m.spareMulti[0]
	m.spareMulti = m.spareMulti[1:]
	b.m = m
	b.wrows = rows
	return b
}
