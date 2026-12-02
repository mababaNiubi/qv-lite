package tsdb

import (
	"sync"
	"unsafe"

	"github.com/mababaNiubi/variant"
)

// walReadChunk is a fixed-capacity slice of WAL entries in insertion order.
type walReadChunk struct {
	keys       []tagCode
	timestamps []int64
	values     []variant.Variant
}

// walReadChunkIndex maps a tag to entry positions within one immutable WAL
// read chunk. It is built lazily on the first read that needs it and kept
// until the buffer is reset, so repeated queries of a sparse tag skip the
// per-entry key scan of every chunk. Only full (immutable) chunks are
// indexed; the active chunk keeps growing and is always scanned directly.
type walReadChunkIndex map[tagCode][]int32

// maxWALTagIndexBytes caps the total estimated size of per-chunk tag indexes
// in one read buffer. Beyond it, no new indexes are built and queries fall
// back to scanning, keeping the read-side memory cost bounded.
const maxWALTagIndexBytes = 8 << 20

// minIndexedChunkEntries skips indexing tiny chunks where a scan is cheaper
// than the map overhead.
const minIndexedChunkEntries = 512

// walReadBuffer is an in-memory, already-decoded read cache for values appended
// to the WAL. Its struct-of-arrays layout avoids walDataEntry's alignment and
// write-only EndPosition cost. It also lets a tag query scan compact keys before
// touching timestamps and Variants. Chunks only bound slice growth; write
// batching remains owned by tableBatcher.
type walReadBuffer struct {
	chunks        []walReadChunk
	activeChunks  int
	total         int
	chunkCap      int
	hasReferences bool

	// tagIndexes/tagIndexSize are read-path caches (see tagIndex). All access
	// is guarded by tagIndexMu; the write path never touches them.
	tagIndexMu   sync.Mutex
	tagIndexes   []walReadChunkIndex
	tagIndexSize int
}

// Keep WAL rotation reuse useful without pinning an entire decoded default
// (64 MiB) WAL per table. CloseBuffer remains the zero-cache option.
const maxRetainedWALReadBufferBytes int64 = 12 << 20

// newWalReadBuffer returns an empty read buffer with the given chunk capacity.
func newWalReadBuffer(chunkCap int) *walReadBuffer {
	return &walReadBuffer{chunkCap: chunkCap}
}

// append adds a WAL entry to the read buffer.
func (b *walReadBuffer) append(e walDataEntry) {
	b.appendValue(e.Key, e.Timestamp, e.Value)
}

// appendValue appends one point to the active chunk, starting a new chunk when
// it is full.
func (b *walReadBuffer) appendValue(key tagCode, timestamp int64, value variant.Variant) {
	if b.activeChunks == 0 || len(b.chunks[b.activeChunks-1].keys) >= b.chunkCap {
		if b.activeChunks == len(b.chunks) {
			b.chunks = append(b.chunks, walReadChunk{
				keys:       make([]tagCode, 0, b.chunkCap),
				timestamps: make([]int64, 0, b.chunkCap),
				values:     make([]variant.Variant, 0, b.chunkCap),
			})
		}
		b.activeChunks++
	}
	chunk := &b.chunks[b.activeChunks-1]
	chunk.keys = append(chunk.keys, key)
	chunk.timestamps = append(chunk.timestamps, timestamp)
	chunk.values = append(chunk.values, value)
	if !b.hasReferences {
		switch value.Type() {
		case variant.TypeString, variant.TypeList, variant.TypeMap:
			b.hasReferences = true
		}
	}
	b.total++
}

// tagIndex returns the lazy tag→positions index for the immutable chunk at c,
// building it from the caller's snapshot of the chunk's keys (the caller
// passes its own copy, so the build never touches write-path state). Returns
// nil for chunks below the size threshold or when the byte budget is spent —
// callers then scan the chunk directly. Positions are valid within the
// caller's snapshot of the chunk, which is immutable once full.
func (b *walReadBuffer) tagIndex(c int, keys []tagCode) walReadChunkIndex {
	b.tagIndexMu.Lock()
	defer b.tagIndexMu.Unlock()
	if c < len(b.tagIndexes) && b.tagIndexes[c] != nil {
		return b.tagIndexes[c]
	}
	if len(keys) < minIndexedChunkEntries || b.tagIndexSize >= maxWALTagIndexBytes {
		return nil
	}
	// No map prealloc: a chunk with few distinct tags (the common case) keeps
	// a tiny map, while high-cardinality chunks grow geometrically. A large
	// fixed hint would waste ~4KB per chunk for single-tag buffers.
	idx := make(map[tagCode][]int32)
	for j, key := range keys {
		idx[key] = append(idx[key], int32(j))
	}
	for len(b.tagIndexes) <= c {
		b.tagIndexes = append(b.tagIndexes, nil)
	}
	b.tagIndexes[c] = idx
	// Rough estimate: map entry overhead plus 4 bytes per position.
	b.tagIndexSize += len(idx)*56 + len(keys)*4
	return idx
}

// resetForReuse releases values that may own heap data and keeps a bounded
// prefix of fixed-size struct-of-arrays chunks for the next WAL rotation.
func (b *walReadBuffer) resetForReuse(maxRetainedBytes int64) {
	b.tagIndexMu.Lock()
	clear(b.tagIndexes)
	b.tagIndexes = nil
	b.tagIndexSize = 0
	b.tagIndexMu.Unlock()
	for i := 0; i < b.activeChunks; i++ {
		chunk := &b.chunks[i]
		if b.hasReferences {
			clear(chunk.values)
		}
		chunk.keys = chunk.keys[:0]
		chunk.timestamps = chunk.timestamps[:0]
		chunk.values = chunk.values[:0]
	}
	chunkBytes := int64(b.chunkCap) * int64(unsafe.Sizeof(tagCode(0))+unsafe.Sizeof(int64(0))+unsafe.Sizeof(variant.Variant{}))
	maxChunks := 0
	if chunkBytes > 0 && maxRetainedBytes > 0 {
		maxChunks = min(len(b.chunks), int(maxRetainedBytes/chunkBytes))
	}
	for i := maxChunks; i < len(b.chunks); i++ {
		b.chunks[i] = walReadChunk{}
	}
	b.chunks = b.chunks[:maxChunks:maxChunks]
	b.activeChunks = 0
	b.total = 0
	b.hasReferences = false
}

// forEach visits every buffered entry in insertion order until fn returns
// false.
func (b *walReadBuffer) forEach(fn func(key tagCode, timestamp int64, value variant.Variant) bool) bool {
	for i := 0; i < b.activeChunks; i++ {
		chunk := &b.chunks[i]
		for j := range chunk.keys {
			if !fn(chunk.keys[j], chunk.timestamps[j], chunk.values[j]) {
				return false
			}
		}
	}
	return true
}

// appendMatching appends the entries of tag within [startTime, endTime].
func (b *walReadBuffer) appendMatching(dst []Point, tag tagCode, startTime, endTime int64) []Point {
	for i := 0; i < b.activeChunks; i++ {
		chunk := &b.chunks[i]
		for j, key := range chunk.keys {
			if key != tag {
				continue
			}
			timestamp := chunk.timestamps[j]
			if timestamp >= startTime && timestamp <= endTime {
				dst = append(dst, Point{Tms: timestamp, V: chunk.values[j]})
			}
		}
	}
	return dst
}

// walTagChunkSnapshot 是某个 WAL 读 chunk 的点内视图。切片头在 WAL 互斥锁下
// 拷贝，之后可无锁迭代：写路径只往已捕获长度之后追加、绝不改写已捕获区间，
// 缓冲区旋转/重置只发生在 flush 期间（被表查询锁排除）。
type walTagChunkSnapshot struct {
	keys       []tagCode
	timestamps []int64
	values     []variant.Variant
}

// walTagFileSnapshot 是一次查询对单个 WAL 文件的点内视图。
type walTagFileSnapshot struct {
	fileName    string         // 文件路径
	closeBuffer bool           // true：CloseBuffer 模式，查询直接从该文件重读
	length      int64          // 快照时刻该文件的有效字节数（closeBuffer 时按它读取）
	needsSort   bool           // 该文件是否保留了乱序（晚到）数据
	rb          *walReadBuffer // 惰性 tag 索引的活缓冲区（closeBuffer 时为 nil）
	indexable   int            // 快照时刻完整（不可变）chunk 的个数
	chunks      []walTagChunkSnapshot
}

// walTagSnapshot 是单次查询对 WAL 读缓存的点内、无竞态视图。只拷贝切片头，
// 开销小且不复制任何点数据。
type walTagSnapshot struct {
	files        []walTagFileSnapshot
	anyNeedsSort bool // 任一文件 needsSort → 走「收集-排序」回退
}

// snapshotTagTime 在 WAL 互斥锁下捕获读缓存视图（查询侧的唯一取快照入口）。
func (ws *walFile) snapshotTagTime() walTagSnapshot {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	snap := walTagSnapshot{files: make([]walTagFileSnapshot, 0, len(ws.walFiles))}
	for i := range ws.walFiles {
		ent := &ws.walFiles[i]
		fs := walTagFileSnapshot{
			fileName:    ent.fileName,
			closeBuffer: ws.config.CloseBuffer,
			length:      ent.length,
			needsSort:   ent.needsSort,
		}
		if fs.needsSort {
			snap.anyNeedsSort = true
		}
		if !fs.closeBuffer && ent.readBuffer != nil {
			rb := ent.readBuffer
			fs.rb = rb
			fs.indexable = rb.activeChunks - 1
			fs.chunks = make([]walTagChunkSnapshot, 0, rb.activeChunks)
			for c := 0; c < rb.activeChunks; c++ {
				chunk := &rb.chunks[c]
				fs.chunks = append(fs.chunks, walTagChunkSnapshot{
					keys:       chunk.keys,
					timestamps: chunk.timestamps,
					values:     chunk.values,
				})
			}
		}
		snap.files = append(snap.files, fs)
	}
	return snap
}
