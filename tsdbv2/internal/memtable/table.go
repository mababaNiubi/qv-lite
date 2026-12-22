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

// Buffer 持有一条序列在本张内存表中的行。写线程追加到 wrows，
// WAL 追加成功后再把新前缀给 rows。读者在内存表锁下取得这个前缀，
// 之后可以无锁读取，因为写线程只追加，已发布的行保持原样。
type Buffer struct {
	id uint32
	s  *Series
	m  *Table // 所属内存表，用于校验封表后 Series.cur 缓存指针是否已过期

	// 已发布视图（仅在 Table.mu 写锁下更新）。
	rows      []Row
	runs      []int32 // 首个 run 之后每个新递增 run 的起始下标（未超 MaxRuns 时维护）
	unordered bool    // 是否出现过时间戳回退
	dup       bool    // 是否出现过相邻同时间戳

	// 写线程私有状态（由 Table.write.mu 串行化，仅写线程或单线程恢复修改）。
	wrows      []Row
	wruns      []int32
	wWild      bool // 乱序 run 超过 MaxRuns(64)，放弃跟踪，读者退化为逐行扫描
	wUnordered bool
	wDup       bool
	block      uint32 // 上次登记入 pubTouched 的块号
}

func (b *Buffer) appendRow(r Row) {
	if len(b.wrows) >= InlineRows && b.m != nil && b.m.writeChunkSlots > 0 {
		b.m.writeAlloc += bufferOverflowBytes
		if len(b.wrows) == InlineRows {
			b.m.writeAlloc += bufferOverflowBytes
		}
		b.wrows = appendBudgeted(b.wrows, r)
	} else if b.m != nil && b.m.writeChunkSlots == 0 && len(b.wrows) == cap(b.wrows) &&
		(cap(b.wrows) == 32 || cap(b.wrows) == 48) &&
		len(b.m.bufs.dense)+b.m.bufs.pagedSeries > 64 {
		// 高基数默认表的序列每表约 33–42 行，Go 的 32→64 会多留 16 行空余；插入 48 行容量档
		// （4→8→16→32→48→64）对 ≤48 行序列不增加分配/拷贝次数。低基数长序列仍走原 Go 增长，
		// 避免多一次 32→48→64 的分配/拷贝。
		nc := 48
		if cap(b.wrows) == 48 {
			nc = 64
		}
		nb := make([]Row, len(b.wrows), nc)
		copy(nb, b.wrows)
		b.wrows = append(nb, r)
	} else {
		b.wrows = append(b.wrows, r)
	}
}

// MaxRuns 限制单序列跟踪的时间递增 run 数量。
// 超过 64 个 run 时逐个二分的开销高于直接全扫，放弃跟踪并置 wWild=true。
const MaxRuns = 64

// noteBreak 记录即将追加在下标 n 的行发生时间戳回退（开启新 run）。
func (b *Buffer) noteBreak(n int) {
	b.wUnordered = true
	if b.wWild {
		return
	}
	if len(b.wruns) == MaxRuns {
		b.wruns, b.wWild = nil, true
		return
	}
	if b.m != nil && b.m.writeChunkSlots > 0 {
		b.m.writeAlloc += bufferRunBytes
		b.wruns = appendBudgeted(b.wruns, int32(n))
	} else {
		b.wruns = append(b.wruns, int32(n))
	}
}

// publishedRuns 返回与当前已发布行数对应的三下标只读 run 切片，防止写线程后续扩容覆盖旧读者视图。
func (b *Buffer) publishedRuns() []int32 {
	if b.wWild || len(b.wruns) == 0 {
		return nil
	}
	return b.wruns[:len(b.wruns):len(b.wruns)]
}

// Table 按序列保存每行 16 字节的无指针数据。封表只交换表指针，
// 把旧表交给刷出和现有读者，行本身留在原处。
//
// 活动期间 mu 保护索引和已发布前缀。写线程登记新序列、发布整个块时
// 才持写锁。封表后行和索引只读。受预算管理的表在最后一份引用释放时
// 归还额度，刷出完成和额度归还有可能发生在不同时间。
type Table struct {
	mu         sync.RWMutex
	bufs       memSeries
	pubTouched []*Buffer // 当前接入块触及的序列缓冲，复用切片
	wtexts     []string  // 写线程独占追加的文本池；Row.Word 存下标
	texts      []string  // 随行前缀同步发布的只读文本切片（受 mu 保护）
	Rows       int
	Bytes      int64
	block      uint32

	writeChunkSlots int          // 为 0 时走普通槽位分配策略；>0 表示启用表级内存预算
	writeRefs       atomic.Int32 // 启用预算时的引用计数（读快照 + 正在刷盘的 commit）
	writeAlloc      int64        // 已分配槽位块及溢出 Row / run 的内存账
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
	return b.rows, b.runs, b.unordered, b.dup, true
}

// Publish 在一次加锁中发布本块修改的全部序列。
// 写线程在共享 WAL 追加成功后调用，使字符串前缀、行前缀与顺序标记原子可见。
func (m *Table) Publish() {
	m.mu.Lock()
	if m.wtexts != nil {
		m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)]
	}
	for _, b := range m.pubTouched {
		n := len(b.wrows)
		b.rows, b.runs = b.wrows[:n:n], b.publishedRuns()
		// 顺序/重复标记一旦在某个块置位就保持为 true，避免历史已发布前缀失去标记。
		b.unordered = b.unordered || b.wUnordered
		b.dup = b.dup || b.wDup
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
		if b := s.cur.Load(); b != nil && b.m == m {
			return b
		}
	}
	b := m.bufs.get(s.ID)
	if b == nil {
		b = m.bufs.alloc(m, s)
		m.mu.Lock()
		m.bufs.add(b)
		m.mu.Unlock()
		m.Bytes += 96
	}
	if cache {
		s.cur.Store(b)
	}
	return b
}

// Detach 清除序列指向本表写缓冲的缓存指针；CAS 保留已经切换到新表的缓存。
func (m *Table) Detach() {
	for b := range m.bufs.buffers {
		b.s.cur.CompareAndSwap(b, nil)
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
	}
	if n := len(b.wrows); n > 0 {
		switch {
		case ts < b.wrows[n-1].TS:
			b.noteBreak(n)
		case ts == b.wrows[n-1].TS:
			b.dup = true
		}
	}
	b.appendRow(Row{ts, word})
	b.rows, b.runs = b.wrows, b.publishedRuns()
	b.unordered = b.unordered || b.wUnordered
	m.Rows++
	m.Bytes += 16
}

// Append 把一行写入写线程私有区 wrows 并记入本块触及集合（每块每序列只记一次）。
// 读视图由 Publish 一次性切换，确保共享 WAL 失败的块永不可见。
func (m *Table) Append(s *Series, r Row, cache bool) {
	b := m.buffer(s, cache)
	if n := len(b.wrows); n > 0 {
		switch {
		case r.TS < b.wrows[n-1].TS:
			b.noteBreak(n)
		case r.TS == b.wrows[n-1].TS:
			b.wDup = true
		}
	}
	b.appendRow(r)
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
	m.pubTouched = m.pubTouched[:0]
}

// Touched 返回本块首次涉及的缓冲，供写线程登记 WAL 的新序列。
func (m *Table) Touched() []*Buffer { return m.pubTouched }

// Series 按 ID 访问封存表中的序列。结果借用本表存储。
func (m *Table) Series() []*Buffer { return m.bufs.sorted() }

func (b *Buffer) Identity() *Series { return b.s }

// View 获取已经发布的序列前缀。调用方持有封存表。
func (b *Buffer) View() ([]Row, []int32, bool, bool) {
	return b.rows, b.runs, b.unordered, b.dup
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
	return slots, m.writeAlloc
}

// TextCapacityBytes 是当前文本索引实际占用的后备数组大小。
func (m *Table) TextCapacityBytes() int64 { return int64(cap(m.wtexts)) * TextHeaderBytes }
