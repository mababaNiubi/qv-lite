package tsdbv2

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// row is one point of a memtable: 16 bytes and no pointer. A series keeps
// its rows in one array rather than in two columns, so that appending a
// point is one append instead of two. On the worker's path that was a
// tenth of the worker's cost at a thousand tags and a fifth at a hundred
// thousand with the tags arriving in any order.
type row struct {
	ts   int64
	word uint64 // float bits, signed integer bits, or a boolean 0/1
}

func floatRow(ts int64, value float64) row { return row{ts, math.Float64bits(value)} }
func (r row) floatValue() float64          { return math.Float64frombits(r.word) }

// seriesBuf is one series' rows in a memtable. The published slice holds
// the rows whose WAL frame is written, so readers may look at them: a
// reader takes it under the memtable's lock and then reads lock-free. The
// worker appends to its own slice and publishes a longer prefix of it
// after each block's frames reached the WAL, and it never modifies a
// range it has published, so a reader holding an older, shorter slice is
// safe.
type seriesBuf struct {
	id uint32
	s  *series
	m  *memtable // owner used to validate the series' current buffer after a seal

	// Published view, changed only under the memtable lock.
	rows      []row
	runs      []int32 // the first row of every run after the first, while they are tracked
	unordered bool    // some published timestamp went backwards
	dup       bool    // two published rows carry the same timestamp

	// Worker-private: guarded by DB.sealMu, and only the worker writes.
	wrows      []row
	wruns      []int32
	wWild      bool // too many runs to track: readers scan the rows one by one
	wUnordered bool
	wDup       bool
	block      uint32 // the block of the last publish
}

func (b *seriesBuf) appendRow(r row) {
	if len(b.wrows) >= seriesSeedRows && b.m != nil && b.m.writeChunkSlots > 0 {
		b.m.writeAlloc += bufferOverflowBytes
		if len(b.wrows) == seriesSeedRows {
			b.m.writeAlloc += bufferOverflowBytes
		}
		b.wrows = appendBudgeted(b.wrows, r)
	} else {
		b.wrows = append(b.wrows, r)
	}
}

// A series' rows arrive in runs: timestamps rise until one goes backwards,
// which starts the next run. A buffer keeps where each run begins, so that
// a query finds its window in every run by binary search: one late row
// costs a query one more search, not a look at every row appended since.
// Beyond maxRuns a buffer gives up and readers scan it, as a search per
// run would cost more than the scan. The flags and the list are published
// with the rows and never change for a published range.
const maxRuns = 64

// noteBreak records that the row about to be appended at index n goes
// backwards. It is the worker's and the replay's bookkeeping, kept apart
// from the hot loop of appendBatch only by being called so rarely.
func (b *seriesBuf) noteBreak(n int) {
	b.wUnordered = true
	if b.wWild {
		return
	}
	if len(b.wruns) == maxRuns {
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
func (b *seriesBuf) publishedRuns() []int32 {
	if b.wWild || len(b.wruns) == 0 {
		return nil
	}
	return b.wruns[:len(b.wruns):len(b.wruns)]
}

// memtable holds rows in per-series arrays: 16 bytes per row and no
// per-row pointers. Sealing it is a pointer swap; the rows themselves are
// not touched.
//
// While the memtable is active, mu guards its index and the published fields
// of its buffers. The writer takes the write side only to register a new
// buffer and to publish rows; a reader takes the read side for one lookup
// and then reads the rows without any lock, because the writer never
// modifies a published range. A sealed memtable no longer changes and needs
// no lock at all.
type memtable struct {
	mu         sync.RWMutex
	bufs       memSeries
	pubTouched []*seriesBuf // series of the current block, reused
	wtexts     []string     // append-only values owned by the writer; row.word is the index
	texts      []string     // prefix published together with its rows, guarded by mu
	rows       int
	bytes      int64
	maxSeq     uint64 // highest WAL frame sequence whose rows are here
	block      uint32
	created    time.Time

	// For the cost tests (flushTiming): when the memtable was queued for a
	// flush, and how long that flush spent sorting out-of-order series.
	sealedAt  int64
	sortNanos int64

	writeChunkSlots int          // zero uses the ordinary slot allocator
	writeRefs       atomic.Int32 // snapshots plus a flusher during commit, if budgeted
	writeAlloc      int64        // slot chunks and retained row or ordering capacity
	writeBytes      int64        // settled reservation, read on final release
}

func newMemtable() *memtable {
	return &memtable{created: time.Now()}
}

func (db *DB) newActiveMemtable() *memtable {
	m := newMemtable()
	if db.writeBudget != nil {
		m.writeChunkSlots = db.writeBudget.slotLimit
	}
	return m
}

// lookup returns the published view of a series' buffer. With locked set the
// memtable may be receiving writes, so the index and the published fields are
// read under the read lock.
func (m *memtable) lookup(sid uint32, locked bool) (rows []row, runs []int32, unordered, dup, ok bool) {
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

// publishAll makes the rows of a drained block visible. It gets every
// series the block touched once, with the worker's rows as they are: the
// worker is the only one to append, and it calls this right after the
// block's frames reached the WAL, so nothing changes in between. The rows
// beyond the published length are appended later and never modify it. The
// lock is taken once for the whole block, not once per series.
func (m *memtable) publishAll(touched []*seriesBuf) {
	m.mu.Lock()
	if m.wtexts != nil {
		m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)]
	}
	for _, b := range touched {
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
func (m *memtable) textSnapshot() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.texts
}

// buffer returns the memtable's buffer for s.id, creating it on first use.
// The series remembers its current buffer, which saves the writer a random
// map lookup for every point. Only the writer calls it.
func (m *memtable) buffer(s *series, cache bool) *seriesBuf {
	if cache {
		if b := s.cur.Load(); b != nil && b.m == m {
			return b
		}
	}
	b := m.bufs.get(s.id)
	if b == nil {
		b = m.bufs.alloc(m, s)
		m.mu.Lock()
		m.bufs.add(b)
		m.mu.Unlock()
		m.bytes += 96
	}
	if cache {
		s.cur.Store(b)
	}
	return b
}

// detach drops the series' pointers to this memtable's buffers, so a
// committed memtable can be collected.
func (m *memtable) detach() {
	for b := range m.bufs.buffers {
		b.s.cur.CompareAndSwap(b, nil)
	}
}

// append restores a WAL row. Recovery is single-threaded, so the row and
// its ordering flags can be published as soon as it is stored.
func (m *memtable) append(s *series, ts int64, val float64) {
	m.appendWord(s, ts, math.Float64bits(val))
}

func (m *memtable) appendWord(s *series, ts int64, word uint64) {
	b := m.bufs.get(s.id)
	if b == nil {
		b = m.bufs.alloc(m, s)
		m.bufs.add(b)
	}
	if n := len(b.wrows); n > 0 {
		switch {
		case ts < b.wrows[n-1].ts:
			b.noteBreak(n)
		case ts == b.wrows[n-1].ts:
			b.dup = true
		}
	}
	b.appendRow(row{ts, word})
	b.rows, b.runs = b.wrows, b.publishedRuns()
	b.unordered = b.unordered || b.wUnordered
	m.rows++
	m.bytes += 16
}
