// Package memtable 保存一张活动或已封存内存表的序列数据。
package memtable

import (
	"math"
	"sync"
	"sync/atomic"
)

// Row 是内存表中的单行定宽数据（16B、无指针，GC 零扫描）。
// 同序列把 TS 和 Word 放在同一结构数组里，追加一次即可完成，避免两列分别 append 拖慢写线程。
type Row struct {
	TS   int64
	Word uint64 // float64 位、int64 位、bool 0/1，或变长表的 wtexts 下标
}

func (r Row) Float64() float64 { return math.Float64frombits(r.Word) }

// Buffer 的地址在本代稳定。首行单独存入无指针行块，旧读者借用它时
// 不会因持有槽位而保活整张表。写线程独占 filled 和升级过程。
// 读者只在 publishedMany 发布后访问 multi，此后指针不再改变。
type Buffer struct {
	s                              *Series
	first                          *[1]Row
	multi                          *multiRows
	block                          uint32
	filled, visible, publishedMany bool
}

type multiRows struct {
	m              *Table
	rows           []Row     // 已发布前缀，受 Table.mu 保护
	wrows          []Row     // 写线程私有，可与已发布前缀共享只追加的底层数组
	order          *runState // 写线程首次回退时分配，读者仅在 unordered 已发布后访问
	unordered, dup bool
	wDup           bool
	nearGrowth     bool   // 仅用作启动检查的提示，不据此封表
	probed         uint32 // 当前块已检查的本线行数
}

type runState struct {
	runs, wruns []int32
	wild        bool
}

func (b *multiRows) appendRow(r Row) {
	if len(b.wrows) < cap(b.wrows) && (len(b.wrows) < SmallRows || b.m.writeChunkSlots == 0) {
		b.wrows = append(b.wrows, r)
		return
	}
	if len(b.wrows) >= SmallRows && b.m.writeChunkSlots > 0 {
		b.m.overflowReserved += bufferOverflowBytes
		if len(b.wrows) == SmallRows {
			b.m.overflowReserved += bufferOverflowBytes
		}
		oldCap := cap(b.wrows)
		b.wrows = appendBudgeted(b.wrows, r)
		if oldCap != cap(b.wrows) {
			b.m.growRows(oldCap, cap(b.wrows))
			if b.nearGrowth {
				b.m.growthBytes -= int64(oldCap) * rowBytes
				b.nearGrowth = false
			}
		}
		return
	} else if b.m.writeChunkSlots == 0 && len(b.wrows) == cap(b.wrows) &&
		(cap(b.wrows) == 32 || cap(b.wrows) == 48) &&
		b.m.bufs.dense+b.m.bufs.pagedSeries > 64 {
		// 高基数默认表的序列每表约 33–42 行，Go 的 32→64 会多留 16 行空余；插入 48 行容量档
		// （4→8→16→32→48→64）对 ≤48 行序列不增加分配/拷贝次数。低基数长序列仍走原 Go 增长，
		// 避免多一次 32→48→64 的分配/拷贝。
		nc := 48
		if cap(b.wrows) == 48 {
			nc = 64
		}
		nb := make([]Row, len(b.wrows), nc)
		copy(nb, b.wrows)
		b.m.growRows(cap(b.wrows), nc)
		b.wrows = nb
	} else {
		oldCap := cap(b.wrows)
		b.wrows = append(b.wrows, r)
		b.m.growRows(oldCap, cap(b.wrows))
		return
	}
	b.wrows = append(b.wrows, r)
}

// MaxRuns 限制单序列跟踪的时间递增 run 数量。
// 超过 64 个 run 时逐个二分的开销高于直接全扫，放弃跟踪并置 wild=true。
const MaxRuns = 64

// noteBreak 记录即将追加在下标 n 的行发生时间戳回退（开启新 run）。
func (b *multiRows) noteBreak(n int) {
	if b.order == nil {
		b.order = &runState{}
		b.m.orderCapacity += orderBytes
		if b.m.writeChunkSlots > 0 {
			b.m.writeAlloc += orderBytes
		}
	}
	o := b.order
	if o.wild {
		return
	}
	if len(o.wruns) == MaxRuns {
		b.m.orderCapacity -= int64(cap(o.wruns)) * 4
		o.wruns = nil
		o.wild = true
		return
	}
	oldCap := cap(o.wruns)
	if b.m.writeChunkSlots > 0 {
		b.m.writeAlloc += bufferRunBytes
		o.wruns = appendBudgeted(o.wruns, int32(n))
	} else {
		o.wruns = append(o.wruns, int32(n))
	}
	b.m.orderCapacity += int64(cap(o.wruns)-oldCap) * 4
}

func (b *multiRows) appendValue(r Row) {
	if n := len(b.wrows); n > 0 {
		prev := b.wrows[n-1].TS
		if r.TS < prev {
			b.noteBreak(n)
		} else if r.TS == prev {
			b.wDup = true
		}
	}
	b.appendRow(r)
}

func (m *Table) appendValue(slot *Buffer, r Row) {
	if !slot.filled {
		slot.first[0] = r
		slot.filled = true
		return
	}
	if slot.multi == nil {
		slot.multi = m.promote(slot.first[0])
	}
	slot.multi.appendValue(r)
}

func (slot *Buffer) publish() {
	slot.visible = true
	// 单点发布保持可内联，不进入多点容量统计。
	if slot.multi != nil {
		slot.publishMany()
	}
}

func (slot *Buffer) publishMany() {
	b := slot.multi
	slot.publishedMany = true
	n := len(b.wrows)
	// 发布时已有本次增量和余量。如果再来同量就可能填满，标记到
	// 下一次扩容。提示只决定是否检查真实接入块，冷线不会触发切表。
	if b.m.writeChunkSlots > 0 {
		b.probed = 0
		if !b.nearGrowth && cap(b.wrows) > SmallRows && cap(b.wrows)-n <= n-len(b.rows) {
			b.nearGrowth = true
			b.m.growthBytes += int64(cap(b.wrows)) * rowBytes
		}
	}
	b.rows = b.wrows[:n:n]
	b.dup = b.wDup
	if o := b.order; o != nil {
		b.unordered = true
		o.runs = o.wruns[:len(o.wruns):len(o.wruns)]
	}
}

// Table 按序列保存每行 16 字节的无指针数据。封表只交换表指针，
// 把旧表交给刷出和现有读者，行本身留在原处。
//
// 活动期间 mu 保护索引和已发布前缀。写线程登记新序列、发布整个块时
// 才持写锁。封表后行和索引只读。受预算管理的表在最后一份引用释放时
// 归还额度，刷出完成和额度归还有可能发生在不同时间。
type Table struct {
	mu                sync.RWMutex
	bufs              memSeries
	pubTouched        []*Buffer // 当前接入块触及的序列缓冲，复用切片
	wtexts            []string  // 写线程独占追加的文本池；Row.Word 存下标
	texts             []string  // 随行前缀同步发布的只读文本切片（受 mu 保护）
	Rows              int
	Bytes             int64
	block             uint32
	spareRows         []Row
	spareMulti        []multiRows
	promoted          int
	slotCapacity      int64
	smallCapacity     int64
	orderCapacity     int64
	overflowCapacity  int64
	growthBytes       int64 // 接近扩容的溢出数组容量之和
	overflowReserved  int64 // 活动期间按行预留，封存后只保留已分配的历代数组
	overflowAllocated int64

	writeChunkSlots int          // 为 0 时走普通槽位分配策略；>0 表示启用表级内存预算
	writeRefs       atomic.Int32 // 启用预算时的引用计数（读快照 + 正在刷盘的 commit）
	writeAlloc      int64        // 槽位块、小数组和 run，溢出 Row 单列
	writeBytes      int64        // 最近一次 Settle 结算后的总预留（最后一份引用释放时归还）
}

func New(slotLimit int) Table {
	return Table{writeChunkSlots: slotLimit}
}

// Series 是写路径携带的稳定序列身份。当前缓冲引用由内存表维护。
type Series struct {
	ID  uint32
	Tag string
	cur atomic.Pointer[Buffer]
}

// Lookup 返回指定序列已发布的只读前缀与顺序标记。
// locked=true 用于仍在接收写入的活动内存表，在读锁下取得索引与前缀快照后即可无锁读取。
func (m *Table) Lookup(sid uint32, locked bool) (rows []Row, runs []int32, unordered, dup, ok bool) {
	if locked {
		m.mu.RLock()
		defer m.mu.RUnlock()
	}
	b := m.bufs.get(sid)
	if b == nil {
		return nil, nil, false, false, false
	}
	rows, runs, unordered, dup = b.View()
	return rows, runs, unordered, dup, len(rows) > 0
}

// Publish 在一次加锁中发布本块修改的全部序列。
// 写线程在共享 WAL 追加成功后调用，使字符串前缀、行前缀与顺序标记原子可见。
func (m *Table) Publish() {
	m.mu.Lock()
	if m.wtexts != nil {
		m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)]
	}
	for _, b := range m.pubTouched {
		b.publish()
	}
	m.mu.Unlock()
}

// Texts 在取得行前缀后调用，返回对应的只读文本表；后续写入只会追加，不会改动已捕获下标的正文。
func (m *Table) Texts() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.texts
}

// buffer 获取或首次创建 s 对应的序列缓冲（仅写线程调用）。
// cache=true 时优先读 Series.cur 原子缓存指针，避免高频写入每个点都做索引查找。
func (m *Table) buffer(s *Series, cache bool) *Buffer {
	if cache {
		cached := s.cur.Load()
		if cached != nil && cached.multi.m == m {
			return cached
		}
	}
	b := m.bufs.get(s.ID)
	if b == nil {
		m.mu.Lock()
		b = m.bufs.alloc(m, s)
		m.bufs.add(b)
		m.mu.Unlock()
		m.Bytes += 96
	} else if cache && b.multi != nil {
		// 回放生成的多点缓冲在首次在线追加时才缓存。
		s.cur.Store(b)
	}
	return b
}

// Detach 清除序列指向本表写缓冲的缓存指针；CAS 保留已经切换到新表的缓存。
func (m *Table) Detach() {
	for b := range m.bufs.buffers {
		if b.multi != nil {
			b.s.cur.CompareAndSwap(b, nil)
		}
	}
}

// RestoreFloat / Restore 用于单线程启动回放，写入行后立即可直接发布读前缀与顺序标记。
func (m *Table) RestoreFloat(s *Series, ts int64, val float64) {
	m.Restore(s, ts, math.Float64bits(val))
}

func (m *Table) Restore(s *Series, ts int64, word uint64) {
	b := m.bufs.get(s.ID)
	if b == nil {
		b = m.bufs.alloc(m, s)
		m.bufs.add(b)
		m.Bytes += 96
	}
	m.appendValue(b, Row{ts, word})
	b.publish()
	m.Rows++
	m.Bytes += 16
}

// Append 把一行写入写线程私有区 wrows 并记入本块触及集合（每块每序列只记一次）。
// 读视图由 Publish 一次性切换，确保共享 WAL 失败的块永不可见。
func (m *Table) Append(s *Series, r Row, cache bool) {
	b := m.buffer(s, cache)
	promoting := b.filled && b.multi == nil
	m.appendValue(b, r)
	if promoting && cache {
		s.cur.Store(b)
	}
	if b.block != m.block {
		b.block = m.block
		if m.writeChunkSlots > 0 {
			m.pubTouched = appendBudgeted(m.pubTouched, b)
		} else {
			m.pubTouched = append(m.pubTouched, b)
		}
	}
}

// BeginBlock 开始收集下一个待发布块的修改。
func (m *Table) BeginBlock() {
	m.block++
	if m.block == 0 {
		for b := range m.bufs.buffers {
			b.block = 0
		}
		m.block = 1
	}
	m.pubTouched = m.pubTouched[:0]
}

// Touched 返回本块首次涉及的缓冲，供写线程登记 WAL 的新序列。
func (m *Table) Touched() []*Buffer { return m.pubTouched }

// SeriesCount 返回本代已建槽数，只在写线程或封表后调用。
func (m *Table) SeriesCount() int { return m.bufs.dense + m.bufs.pagedSeries }

// Series 按 ID 访问封存表中的序列。结果借用本表存储。
func (m *Table) Series() func(func(*Buffer) bool) { return m.bufs.sorted }

func (b *Buffer) Identity() *Series { return b.s }

// View 获取已经发布的序列前缀。调用方持有封存表。
func (slot *Buffer) View() ([]Row, []int32, bool, bool) {
	if !slot.visible {
		return nil, nil, false, false
	}
	if !slot.publishedMany {
		return slot.first[:], nil, false, false
	}
	b := slot.multi
	if b.unordered {
		return b.rows, b.order.runs, true, b.dup
	}
	return b.rows, nil, false, b.dup
}

// AppendTexts 暂存文本并返回首个值的索引。值和行前缀同时发布。
func (m *Table) AppendTexts(values []string) int {
	start, capacity := len(m.wtexts), cap(m.wtexts)
	m.wtexts = append(m.wtexts, values...)
	m.Bytes += int64(cap(m.wtexts)-capacity) * TextHeaderBytes
	return start
}

// FinishTextReplay 在单线程回放中补齐可见文本前缀。
func (m *Table) FinishTextReplay() { m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)] }

// Retain 为刷出任务或新快照增加一份内存表引用。
func (m *Table) Retain() { m.writeRefs.Add(1) }

// Release 归还引用。最后一个引用的调用方拿到应归还的字节。
func (m *Table) Release() int64 {
	if m.writeRefs.Add(-1) == 0 {
		return m.writeBytes
	}
	return 0
}

func (m *Table) Reserved() int64 { return m.writeBytes }

// Allocation 返回已分配槽和这张表为后备数组计入的字节。
func (m *Table) Allocation() (slots, owned int64) {
	for _, chunk := range m.bufs.chunks {
		slots += int64(cap(chunk)) * SlotBytes
	}
	return slots, m.writeAlloc + m.overflowReserved
}

// TextCapacityBytes 是当前文本索引实际占用的后备数组大小。
func (m *Table) TextCapacityBytes() int64 { return int64(cap(m.wtexts)) * TextHeaderBytes }
