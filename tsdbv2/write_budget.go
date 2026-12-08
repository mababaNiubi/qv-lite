package tsdbv2

import (
	"errors"
	"fmt"
	"math"
)

var (
	ErrWriteBufferOptions = errors.New("tsdbv2: write-buffer budget requires a standalone table and at least 64 KiB")
	ErrWriteBatchTooLarge = errors.New("tsdbv2: batch exceeds write-buffer capacity")
	ErrWALFrameTooLarge   = errors.New("tsdbv2: WAL frame exceeds recovery budget")
)

const (
	// One credit per live row covers its backing array, older arrays kept
	// by readers during growth, ordering offsets and publication pointers.
	bufferRowBytes = int64(128)
	// A slot uses 200 B on 64-bit Go. Chunk growth leaves fewer than one
	// spare slot per live series in aggregate. Allow for the slot index too.
	bufferSeriesBytes = int64(512)
	// Ingest and frame construction retain a copy separate from the table.
	// WAL scratch may grow across columns transiently, then is trimmed
	// back to the fixed workspace before giving the block credit back.
	bufferTransientBytes = int64(256)
	bufferIngestBytes    = int64(32) // point and batch boundary capacity
	bufferRowReservation = bufferRowBytes + bufferSeriesBytes + bufferTransientBytes
	walReaderWorkspace   = 8 << 10
)

// WriteBufferStats reports reservation bytes, including conservative headroom.
// A zero Limit indicates that write-buffer budgeting is disabled.
type WriteBufferStats struct {
	Limit, Used, Peak int64
	Waiting           int
}

type writeBufferBudget struct {
	stats        WriteBufferStats
	workspace    int64
	maxBatchRows int
	pressure     bool
}

func newWriteBufferBudget(limit int64) (*writeBufferBudget, error) {
	if limit == 0 {
		return nil, nil
	}
	if limit < 64<<10 {
		return nil, ErrWriteBufferOptions
	}
	workspace := min(limit/16, 512<<10)
	maxRows := min((limit-workspace-walReaderWorkspace)/(bufferRowReservation+bufferIngestBytes), int64(math.MaxInt32/128))
	return &writeBufferBudget{
		stats:     WriteBufferStats{Limit: limit, Used: workspace, Peak: workspace},
		workspace: workspace, maxBatchRows: int(maxRows),
	}, nil
}

// WriteBufferStats returns the current state and lifetime peak of the
// reservations, including the WAL workspace retained between batches.
func (db *DB) WriteBufferStats() WriteBufferStats {
	if db.writeBudget == nil {
		return WriteBufferStats{}
	}
	db.ingest.mu.Lock()
	defer db.ingest.mu.Unlock()
	return db.writeBudget.stats
}

func (b *writeBufferBudget) add(n int64) {
	b.stats.Used += n
	b.stats.Peak = max(b.stats.Peak, b.stats.Used)
}

// reserveWriteBlock runs under ingest.mu, before a tag can be registered.
func (db *DB) reserveWriteBlock(n int) (*ingestBlock, error) {
	b, in := db.writeBudget, &db.ingest
	if n > b.maxBatchRows {
		return nil, fmt.Errorf("%w: %d rows, maximum %d", ErrWriteBatchTooLarge, n, b.maxBatchRows)
	}
	for {
		if in.err != nil {
			return nil, in.err
		}
		if err := db.err(); err != nil {
			return nil, err
		}
		blk := in.active
		capacity := max(n, in.blockPoints)
		need := int64(n) * bufferRowReservation
		fresh := blk == nil || n > cap(blk.pts)-len(blk.pts)
		var spare *ingestBlock
		if fresh {
			if len(in.free) > 0 {
				spare = in.free[0]
				if cap(spare.pts) < n {
					b.stats.Used -= spare.reserved
					in.free[0] = nil
					in.free = in.free[:0]
					spare = nil
				}
			}
			if spare == nil {
				need += int64(capacity) * bufferIngestBytes
			}
		}
		if need <= b.stats.Limit-b.stats.Used && len(in.queue) < in.maxQueued {
			if fresh {
				db.freezeLocked()
				blk = spare
				if blk != nil {
					in.free[0], in.free = nil, in.free[:0]
				} else {
					blk = &ingestBlock{
						pts: make([]ingestPoint, 0, capacity), frameEnds: make([]int, 0, capacity),
					}
				}
				in.active = blk
			}
			blk.reserved += need
			b.add(need)
			return blk, nil
		}
		if need > b.stats.Limit-b.stats.Used {
			// The ingest worker seals even a partially filled table after
			// publishing queued batches. The caller waits without sealMu.
			if !b.pressure {
				b.pressure = true
				in.cond.Broadcast()
			}
			b.stats.Waiting++
			in.cond.Wait()
			b.stats.Waiting--
		} else {
			in.cond.Wait()
		}
	}
}

// Called with ingest.mu held. Cache one normal-sized block and keep its
// reservation while the backing arrays are still owned by the engine.
func (db *DB) recycleWriteBlock(blk *ingestBlock) {
	b, in := db.writeBudget, &db.ingest
	b.stats.Used -= blk.reserved
	if len(in.free) == 0 && !in.closing && cap(blk.pts) <= in.blockPoints {
		clear(blk.pts)
		blk.pts, blk.frameEnds, blk.batches = blk.pts[:0], blk.frameEnds[:0], 0
		blk.reserved = int64(cap(blk.pts)) * bufferIngestBytes
		b.stats.Used += blk.reserved
		in.free = append(in.free, blk)
	} else {
		blk.pts, blk.frameEnds = nil, nil
	}
}

func (db *DB) closeWriteBuffer() {
	db.walBuf, db.frameB = nil, frameBuilder{}
	in := &db.ingest
	in.mu.Lock()
	for _, blk := range in.free {
		db.writeBudget.stats.Used -= blk.reserved
	}
	in.free = nil
	in.mu.Unlock()
	db.returnWriteBuffer(db.writeBudget.workspace)
}

func (db *DB) trimWriteWorkspace() {
	f := &db.frameB
	retained := int64(cap(db.walBuf)) + int64(cap(f.sid.b)) + int64(cap(f.time.b)) +
		int64(cap(f.vals.b)) + int64(cap(f.raw.b)) + 8*int64(cap(f.mask))
	if retained > db.writeBudget.workspace {
		db.walBuf, db.frameB = nil, frameBuilder{}
	}
}

func (db *DB) returnWriteBuffer(n int64) {
	if n == 0 {
		return
	}
	db.ingest.mu.Lock()
	db.writeBudget.stats.Used -= n
	db.ingest.cond.Broadcast()
	db.ingest.mu.Unlock()
}

func (db *DB) notifyWriteBuffer() {
	if db.writeBudget != nil {
		db.ingest.mu.Lock()
		db.ingest.cond.Broadcast()
		db.ingest.mu.Unlock()
	}
}

// A commit already in flight can release the needed credit. Wait for that
// result before sealing another partially filled table. Even when a reader
// pins the committed rows, the flush worker wakes admission on completion.
func (db *DB) sealForWritePressure() {
	db.sealMu.Lock()
	defer db.sealMu.Unlock()
	db.mu.Lock()
	draining := db.flushing || len(db.sealedQ) > 0
	db.mu.Unlock()
	if !draining {
		db.sealLocked()
	}
}

func (m *memtable) writeBufferCharge(rows, series int) int64 {
	return int64(m.rows-rows)*bufferRowBytes +
		int64(len(m.bufs.dense)+len(m.bufs.sparse)-series)*bufferSeriesBytes
}

func (db *DB) releaseWriteMemtable(m *memtable) {
	if m != nil && m.writeRefs.Add(-1) == 0 {
		db.returnWriteBuffer(m.writeBytes)
	}
}
