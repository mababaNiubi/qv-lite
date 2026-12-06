package tsdbv2

import (
	"encoding/binary"
	"hash/maphash"
	"io"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
)

// The catalog record length includes the four-byte series ID.
const maxSeriesName = math.MaxUint32 - 4

var hashSeed = maphash.MakeSeed()

func hashTag(s string) uint64 { return maphash.String(hashSeed, s) }

// series is one named sequence. Everything but the cached latest row and
// the current-buffer pointer is immutable after creation.
//
// The latest row is not kept up to date on the write path: that cost a
// round of atomics per series per block for the sake of one query. Query-
// Latest reads the memtables itself and caches only the newest row among
// the committed parts, which nothing changes between two commits. The
// cache is published through a sequence lock, so a reader takes no lock.
type series struct {
	id   uint32
	name string

	lastSeq atomic.Uint32 // 0 = nothing cached, odd = an update in flight
	lastTs  atomic.Int64
	lastVal atomic.Uint64 // float64 bits
	lastGen atomic.Uint64 // the commit generation the cache was made at

	// cur is the series' buffer in the memtable being written. It saves
	// the worker a random map lookup per point, and is cleared when that
	// memtable is committed so it never keeps an old memtable alive.
	cur atomic.Pointer[seriesBuf]
}

// setCommitted caches the newest row among the committed parts as of
// commit generation gen. Several readers may fill the same series at the
// same time, so the sequence lock is taken with a compare-and-swap.
func (s *series) setCommitted(ts int64, val float64, gen uint64) {
	for {
		seq := s.lastSeq.Load()
		if seq&1 == 1 {
			runtime.Gosched()
			continue
		}
		if s.lastSeq.CompareAndSwap(seq, seq|1) {
			s.lastTs.Store(ts)
			s.lastVal.Store(math.Float64bits(val))
			s.lastGen.Store(gen)
			s.lastSeq.Store(seq + 2)
			return
		}
	}
}

// committed returns the cached row when it was made at generation gen.
func (s *series) committed(gen uint64) (ts int64, val float64, ok bool) {
	for {
		seq := s.lastSeq.Load()
		if seq == 0 {
			return 0, 0, false
		}
		if seq&1 == 1 {
			runtime.Gosched()
			continue
		}
		ts, val = s.lastTs.Load(), math.Float64frombits(s.lastVal.Load())
		cached := s.lastGen.Load()
		if s.lastSeq.Load() == seq {
			return ts, val, cached == gen
		}
	}
}

type catalogShard struct {
	sync.RWMutex
	m map[string]*series
}

// seriesCache is a lock-free direct-mapped probe table in front of the
// sharded maps. A slot holds an immutable *series; a colliding tag simply
// falls through to its shard.
type seriesCache struct {
	slot []atomic.Pointer[series]
	mask uint64
}

// catalog maps tag names to series ids. It is the only state that grows
// with the series count. Records are appended to the SERIES file, each with
// a CRC, and reach the OS before the WAL frame that first references them.
type catalog struct {
	shards  []catalogShard
	cache   atomic.Pointer[seriesCache]
	nextID  atomic.Uint32
	f       *os.File
	mu      sync.Mutex
	pending []byte // series records not yet handed to the OS
	dirty   bool   // records written since the last fsync
}

const catalogShards = 256

func newSeriesCache(size int) *seriesCache {
	return &seriesCache{slot: make([]atomic.Pointer[series], size), mask: uint64(size - 1)}
}

func openCatalog(path string) (*catalog, error) {
	c := &catalog{shards: make([]catalogShard, catalogShards)}
	for i := range c.shards {
		c.shards[i].m = make(map[string]*series)
	}
	c.cache.Store(newSeriesCache(1024))
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	off := 0
	for off+8 <= len(data) {
		length := binary.LittleEndian.Uint32(data[off:])
		if length < 4 || uint64(length) > uint64(len(data)-off-8) {
			break
		}
		n := int(length)
		body := data[off+8 : off+8+n]
		if crc32c(body) != binary.LittleEndian.Uint32(data[off+4:]) {
			break
		}
		id := binary.LittleEndian.Uint32(body[:4])
		s := &series{id: id, name: string(body[4:])}
		sh := &c.shards[hashTag(s.name)&(catalogShards-1)]
		sh.m[s.name] = s
		if id >= c.nextID.Load() {
			c.nextID.Store(id + 1)
		}
		off += 8 + n
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if off < len(data) {
		// A torn record ends the log; later appends must not follow it.
		if err := f.Truncate(int64(off)); err != nil {
			f.Close()
			return nil, err
		}
	}
	if _, err := f.Seek(int64(off), io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	c.f = f
	c.rebuildCache()
	return c, nil
}

// resolve returns the series named tag, or nil.
func (c *catalog) resolve(tag string) *series {
	h := hashTag(tag)
	t := c.cache.Load()
	if s := t.slot[h&t.mask].Load(); s != nil && s.name == tag {
		return s
	}
	sh := &c.shards[h&(catalogShards-1)]
	sh.RLock()
	s := sh.m[tag]
	sh.RUnlock()
	if s != nil {
		t.slot[h&t.mask].CompareAndSwap(nil, s)
	}
	return s
}

// create appends a new series. The caller serializes writers.
func (c *catalog) create(tag string) *series {
	h := hashTag(tag)
	sh := &c.shards[h&(catalogShards-1)]
	sh.Lock()
	if s, ok := sh.m[tag]; ok {
		sh.Unlock()
		return s
	}
	s := &series{id: c.nextID.Add(1) - 1, name: tag}
	sh.m[tag] = s
	sh.Unlock()

	c.mu.Lock()
	off := len(c.pending)
	c.pending = binary.LittleEndian.AppendUint32(c.pending, 0)
	c.pending = binary.LittleEndian.AppendUint32(c.pending, 0)
	c.pending = binary.LittleEndian.AppendUint32(c.pending, s.id)
	c.pending = append(c.pending, tag...)
	binary.LittleEndian.PutUint32(c.pending[off:], uint32(4+len(tag)))
	binary.LittleEndian.PutUint32(c.pending[off+4:], crc32c(c.pending[off+8:]))

	c.mu.Unlock()
	t := c.cache.Load()
	t.slot[h&t.mask].CompareAndSwap(nil, s)
	// Ids are dense, so nextID is the series count. Keep four slots per
	// series; a full table collides and pushes lookups to the shards.
	if int(c.nextID.Load()) > len(t.slot)/4 {
		c.rebuildCache()
	}
	return s
}

// rebuildCache sizes the probe table to four slots per series. Ids are
// never reused, so nextID is the series count.
func (c *catalog) rebuildCache() {
	size := 1024
	for size < 4*int(c.nextID.Load()) && size < 1<<26 {
		size *= 2
	}
	next := newSeriesCache(size)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.RLock()
		for _, s := range sh.m {
			next.slot[hashTag(s.name)&next.mask].Store(s)
		}
		sh.RUnlock()
	}
	c.cache.Store(next)
}

// flushPending hands the staged series records to the OS. It must run
// before the WAL frame that references them, so a drain calls it on the
// writer's goroutine or on a reader's.
func (c *catalog) flushPending() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pending) == 0 {
		return nil
	}
	_, err := c.f.Write(c.pending)
	c.pending = c.pending[:0]
	c.dirty = true
	return err
}

func (c *catalog) sync() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.dirty {
		return nil
	}
	if err := c.f.Sync(); err != nil {
		return err
	}
	c.dirty = false
	return nil
}

// byID returns every series keyed by id. It is used once per recovery.
func (c *catalog) byID() map[uint32]*series {
	m := make(map[uint32]*series, c.nextID.Load())
	for i := range c.shards {
		sh := &c.shards[i]
		sh.RLock()
		for _, s := range sh.m {
			m[s.id] = s
		}
		sh.RUnlock()
	}
	return m
}

func (c *catalog) count() int {
	n := 0
	for i := range c.shards {
		c.shards[i].RLock()
		n += len(c.shards[i].m)
		c.shards[i].RUnlock()
	}
	return n
}

func (c *catalog) close() error {
	if c.f == nil {
		return nil
	}
	err := c.f.Close()
	c.f = nil
	return err
}
