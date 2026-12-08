// Package memtable 保存一张活动或已封存内存表的序列数据。
package memtable

import (
	"math"
	"sync"
	"sync/atomic"
)

// Row is one point of a Table: 16 bytes and no pointer. A Series keeps
// its rows in one array rather than in two columns, so that appending a
// point is one append instead of two. On the worker's path that was a
// tenth of the worker's cost at a thousand tags and a fifth at a hundred
// thousand with the tags arriving in any order.
type Row struct {
	TS   int64
	Word uint64 // float bits, signed integer bits, or a boolean 0/1
}

func (r Row) Float64() float64 { return math.Float64frombits(r.Word) }

// Buffer 持有一条序列在本张内存表中的行。写线程追加到 wrows，
// WAL 追加成功后再把新前缀给 rows。读者在内存表锁下取得这个前缀，
// 之后可以无锁读取，因为写线程只追加，已发布的行保持原样。
type Buffer struct {
	id uint32
	s  *Series
	m  *Table // owner used to validate the Series' current buffer after a seal

	// Published view, changed only under the Table lock.
	rows      []Row
	runs      []int32 // the first Row of every run after the first, while they are tracked
	unordered bool    // some published timestamp went backwards
	dup       bool    // two published rows carry the same timestamp

	// Worker-private: guarded by DB.write.mu, and only the worker writes.
	wrows      []Row
	wruns      []int32
	wWild      bool // too many runs to track: readers scan the rows one by one
	wUnordered bool
	wDup       bool
	block      uint32 // the block of the last publish
}

func (b *Buffer) appendRow(r Row) {
	if len(b.wrows) >= InlineRows && b.m != nil && b.m.writeChunkSlots > 0 {
		b.m.writeAlloc += bufferOverflowBytes
		if len(b.wrows) == InlineRows {
			b.m.writeAlloc += bufferOverflowBytes
		}
		b.wrows = appendBudgeted(b.wrows, r)
	} else {
		b.wrows = append(b.wrows, r)
	}
}

// A Series' rows arrive in runs: timestamps rise until one goes backwards,
// which starts the next run. A buffer keeps where each run begins, so that
// a query finds its window in every run by binary search: one late Row
// costs a query one more search, not a look at every Row appended since.
// Beyond maxRuns a buffer gives up and readers scan it, as a search per
// run would cost more than the scan. The flags and the list are published
// with the rows and never change for a published range.
const MaxRuns = 64

// noteBreak records that the Row about to be appended at index n goes
// backwards. It is the worker's and the replay's bookkeeping, kept apart
// from the hot loop of appendBatch only by being called so rarely.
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

// publishedRuns is the list of runs to publish with len(wrows) rows: every
// run start lies inside those rows, and the three-index slice keeps the
// worker's later appends to the list out of the readers' sight, as with
// the rows.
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
	pubTouched []*Buffer // Series of the current block, reused
	wtexts     []string  // append-only values owned by the writer; Row.Word is the index
	texts      []string  // prefix published together with its rows, guarded by mu
	Rows       int
	Bytes      int64
	block      uint32

	writeChunkSlots int          // zero uses the ordinary slot allocator
	writeRefs       atomic.Int32 // snapshots plus a flusher during commit, if budgeted
	writeAlloc      int64        // slot chunks and retained Row or ordering capacity
	writeBytes      int64        // settled reservation, read on final release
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

// lookup returns the published view of a Series' buffer. With locked set the
// Table may be receiving writes, so the index and the published fields are
// read under the read lock.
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

// publishAll 在一次加锁中发布本块修改的全部序列。
// 写线程在 WAL 追加成功后调用。字符串前缀及其行索引同时可见。
func (m *Table) Publish() {
	m.mu.Lock()
	if m.wtexts != nil {
		m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)]
	}
	for _, b := range m.pubTouched {
		n := len(b.wrows)
		b.rows, b.runs = b.wrows[:n:n], b.publishedRuns()
		// A flag, once set by any block, stays set.
		b.unordered = b.unordered || b.wUnordered
		b.dup = b.dup || b.wDup
	}
	m.mu.Unlock()
}

// Call after capturing the rows. The writer may have published further
// values, but never changes the bytes or indices of the captured prefix.
func (m *Table) Texts() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.texts
}

// buffer returns the Table's buffer for s.ID, creating it on first use.
// The Series remembers its current buffer, which saves the writer a random
// map lookup for every point. Only the writer calls it.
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

// detach 移除序列到本表写缓冲的缓存指针。比较交换保留已经切到新表的缓存。
func (m *Table) Detach() {
	for b := range m.bufs.buffers {
		b.s.cur.CompareAndSwap(b, nil)
	}
}

// append restores a WAL Row. Recovery is single-threaded, so the Row and
// its ordering flags can be published as soon as it is stored.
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

// appendUnpublished 写入一行并记录本块修改的序列。相同的序列只登记一次。
// 内存表中的读视图由 publishAll 一次发布，WAL 出错的块不会进入读视图。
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
