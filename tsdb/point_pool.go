package tsdb

import (
	"sync"
	"sync/atomic"
	"unsafe"
)

// pointChunkSize is the number of points per pooled result chunk.
const pointChunkSize = 4096

// pointCollector accumulates Points in fixed-size chunks to avoid slice
// reallocation copies during large reads. Each chunk is 4096 points (~64KB).
type pointCollector struct {
	chunks [][]Point
	total  int
}

// pointChunkPool reuses query result chunks with a hard byte cap. A plain
// sync.Pool would keep every chunk a huge query ever pooled until two GC
// cycles run; with no allocation pressure (idle server) that pins the full
// result backing arrays in memory indefinitely. The capped pool drops chunks
// beyond the cap at put time, so retention is deterministic regardless of GC
// timing. A sharded variant keeps the retention semantics while spreading
// concurrent queries across per-shard mutexes (a single global mutex showed
// up as a contention point in concurrent materialized benchmarks; sync.Pool
// was tried instead but its GC-driven clearing destroyed chunk reuse and
// measurably increased allocation under load).
var pointChunkPool = shardedChunkPool{shards: 16, maxBytesPerShard: (64 << 20) / 16}

// cappedChunkPool is a mutex-guarded chunk pool bounded by a byte cap.
type cappedChunkPool struct {
	mu       sync.Mutex
	free     [][]Point
	bytes    int
	maxBytes int
}

// get returns a pooled chunk, or a fresh one when the pool is empty.
func (p *cappedChunkPool) get() []Point {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := len(p.free); n > 0 {
		c := p.free[n-1]
		p.free = p.free[:n-1]
		p.bytes -= cap(c) * int(unsafe.Sizeof(Point{}))
		return c
	}
	return make([]Point, 0, pointChunkSize)
}

// tryGet pops a pooled chunk without allocating; nil when the shard is empty.
func (p *cappedChunkPool) tryGet() []Point {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := len(p.free); n > 0 {
		c := p.free[n-1]
		p.free = p.free[:n-1]
		p.bytes -= cap(c) * int(unsafe.Sizeof(Point{}))
		return c
	}
	return nil
}

// put returns a chunk, dropping it when it would exceed the byte cap.
func (p *cappedChunkPool) put(c []Point) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.bytes+cap(c)*int(unsafe.Sizeof(Point{})) > p.maxBytes {
		return // drop oversized/excess chunks; GC reclaims them
	}
	p.free = append(p.free, c)
	p.bytes += cap(c) * int(unsafe.Sizeof(Point{}))
}

// shardedChunkPool routes chunk get/put across per-shard capped pools with a
// lock-free round-robin counter, so concurrent queries rarely contend on the
// same shard mutex while total retention stays bounded (shards × per-shard
// cap).
type shardedChunkPool struct {
	once             sync.Once
	shards           int
	maxBytesPerShard int
	shardCursor      atomic.Uint64
	pools            []cappedChunkPool
}

// get returns a chunk from the round-robin shard, falling back to the previous
// shard to keep single-goroutine get/put pairs on the same shard.
func (p *shardedChunkPool) get() []Point {
	p.ensure()
	i := p.shardCursor.Add(1) % uint64(p.shards)
	if c := p.pools[i].tryGet(); c != nil {
		return c
	}
	// 单 goroutine 顺序查询场景：上一轮 put 落在片 i-1（get/put 都轮转
	// 递增），miss 当前片时试上一片，避免小结果查询每轮重新分配 chunk。
	// 并发场景下各片都被填充，第二片只作兜底。
	if c := p.pools[(i+uint64(p.shards)-1)%uint64(p.shards)].tryGet(); c != nil {
		return c
	}
	return p.pools[i].get()
}

// put returns a chunk to the round-robin shard.
func (p *shardedChunkPool) put(c []Point) {
	p.ensure()
	i := p.shardCursor.Add(1) % uint64(p.shards)
	p.pools[i].put(c)
}

// ensure lazily creates the per-shard pools exactly once.
func (p *shardedChunkPool) ensure() {
	// sync.Once: 并发首个查询同时触发初始化时，保证 pools 只被构造一次
	// 且构造结果对所有 goroutine 可见（无同步的懒初始化是 data race）。
	p.once.Do(func() {
		p.pools = make([]cappedChunkPool, p.shards)
		for i := range p.pools {
			p.pools[i].maxBytes = p.maxBytesPerShard
		}
	})
}

// append adds one point, starting a new chunk when the current one is full.
func (c *pointCollector) append(p Point) {
	n := len(c.chunks)
	if n == 0 || len(c.chunks[n-1]) >= pointChunkSize {
		c.chunks = append(c.chunks, pointChunkPool.get())
		n++
	}
	c.chunks[n-1] = append(c.chunks[n-1], p)
	c.total++
}

// result flattens all chunks into a single pre-allocated slice and returns
// chunk memory to the pool for reuse. The full backing array is zeroed before
// returning each chunk to the pool so the GC does not scan stale pointers
// inside variant.Variant values.
//
// A nearly-full single chunk (total > half the chunk size) is returned
// directly without the flatten copy: its backing array's tail is zeroed by
// the pool discipline (fresh make or cleared on put), so the extra capacity
// carries no stale pointers. Smaller results keep the flatten path so a
// 100-point query does not pin a 98KB chunk.
func (c *pointCollector) result() []Point {
	if c.total > pointChunkSize/2 && len(c.chunks) == 1 {
		out := c.chunks[0][:c.total]
		c.chunks = c.chunks[:0]
		c.total = 0
		return out
	}
	out := make([]Point, 0, c.total)
	for _, chunk := range c.chunks {
		out = append(out, chunk...)
		clear(chunk)
		chunk = chunk[:0]
		pointChunkPool.put(chunk)
	}
	c.chunks = c.chunks[:0]
	c.total = 0
	return out
}
