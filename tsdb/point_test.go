package tsdb

import (
	"testing"
	"unsafe"
)

// TestPointChunkPoolCap verifies the capped pool drops chunks beyond its byte
// budget instead of retaining the whole result of a huge query.
func TestPointChunkPoolCap(t *testing.T) {
	chunkBytes := pointChunkSize * int(unsafe.Sizeof(Point{}))
	pool := cappedChunkPool{maxBytes: chunkBytes * 3} // room for 3 chunks
	var chunks [][]Point
	for i := 0; i < 10; i++ {
		c := pool.get()
		if cap(c) != pointChunkSize {
			t.Fatalf("chunk cap = %d, want %d", cap(c), pointChunkSize)
		}
		chunks = append(chunks, c)
	}
	for _, c := range chunks {
		pool.put(c)
	}
	if len(pool.free) != 3 {
		t.Fatalf("pool retained %d chunks, want 3 (cap enforced)", len(pool.free))
	}
	// Re-get keeps returning valid chunks.
	for i := 0; i < 5; i++ {
		if c := pool.get(); cap(c) != pointChunkSize {
			t.Fatalf("reuse chunk cap = %d", cap(c))
		}
	}
}
