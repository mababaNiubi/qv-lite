package engine

import (
	"runtime"
	"sync/atomic"
)

// For a bounded miss, row.Tms is an upper bound on this series in the
// committed extents. Only an exact entry supplies a value to a reader.
type committedEntry struct {
	row       wordSample
	boundOnly bool
}

// One entry per series, filled by concurrent readers. The sequence lock
// publishes the value, bound flag and commit generation together.
type committedCache struct {
	seq       atomic.Uint32 // zero if empty, odd while updating
	boundOnly atomic.Bool
	TS        atomic.Int64
	val       atomic.Uint64
	gen       atomic.Uint64
}

func (c *committedCache) store(gen uint64, entry committedEntry) {
	for {
		seq := c.seq.Load()
		if seq&1 == 1 {
			runtime.Gosched()
			continue
		}
		if c.seq.CompareAndSwap(seq, seq|1) {
			c.TS.Store(entry.row.Tms)
			c.val.Store(entry.row.V)
			c.boundOnly.Store(entry.boundOnly)
			c.gen.Store(gen)
			c.seq.Store(seq + 2)
			return
		}
	}
}

func (c *committedCache) load(gen uint64) (committedEntry, bool) {
	for {
		seq := c.seq.Load()
		if seq == 0 {
			return committedEntry{}, false
		}
		if seq&1 == 1 {
			runtime.Gosched()
			continue
		}
		entry := committedEntry{
			row:       wordSample{Tms: c.TS.Load(), V: c.val.Load()},
			boundOnly: c.boundOnly.Load(),
		}
		cached := c.gen.Load()
		if c.seq.Load() == seq {
			return entry, gen == cached
		}
	}
}
