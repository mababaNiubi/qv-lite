package engine

import (
	"errors"
	"fmt"
	"math"
	"unsafe"
)

var (
	ErrWriteBufferOptions = errors.New("tsdbv2: write-buffer budget requires a standalone table and at least 64 KiB")
	ErrWriteBatchTooLarge = errors.New("tsdbv2: batch exceeds write-buffer capacity")
	ErrWALFrameTooLarge   = errors.New("tsdbv2: WAL frame exceeds recovery budget")
)

const (
	bufferSlotBytes = int64(unsafe.Sizeof(seriesSlot{}))
	// Explicitly doubled slices can retain fewer than four elements of
	// storage per entry across growth, including an old backing array.
	bufferDenseBytes   = 4 * int64(unsafe.Sizeof((*seriesBuf)(nil)))
	bufferChunkBytes   = 4 * int64(unsafe.Sizeof([]seriesSlot(nil)))
	bufferRunBytes     = 4 * int64(unsafe.Sizeof(int32(0)))
	bufferTouchedBytes = 2 * int64(unsafe.Sizeof((*seriesBuf)(nil)))
	bufferSparseBytes  = int64(96) // reserve for the sparse Go map index
	// At an overflow-row growth boundary, the cumulative capacities
	// 8+16+...+C occupy 16*(2*C-8) bytes. The first row outside the
	// seed reserves 128 B, and 64 B for each additional row covers
	// that geometric sum, including arrays still reachable by readers.
	bufferOverflowBytes  = 4 * int64(unsafe.Sizeof(row{}))
	bufferMemReservation = bufferSlotBytes + bufferSparseBytes +
		bufferChunkBytes + bufferRunBytes + bufferTouchedBytes + 2*bufferOverflowBytes
	// Ingest and frame construction retain a copy separate from the table.
	// WAL scratch may grow across columns transiently, then is trimmed
	// back to the fixed workspace before giving the block credit back.
	bufferTransientBytes = int64(256)
	bufferIngestBytes    = int64(32) // point and batch boundary capacity
	bufferRowReservation = bufferMemReservation + bufferTransientBytes
	walReaderWorkspace   = 8 << 10
)

// WriteBufferStats 统计写入保留额度和预留余量。Limit 为零表示未启用。
type WriteBufferStats struct {
	Limit, Used, Peak int64
	Waiting           int
}

type writeBufferBudget struct {
	stats        WriteBufferStats
	workspace    int64
	maxBatchRows int
	slotLimit    int
	slotSlack    int64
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
	// Charge one partly used ending chunk to a block. A small budget
	// uses smaller chunks so this headroom doesn't dominate admission.
	slotLimit := int(min(limit/4096, seriesChunkSlots))
	slotSlack := int64(slotLimit-1) * bufferSlotBytes
	maxRows := min((limit-workspace-walReaderWorkspace-slotSlack)/(bufferRowReservation+bufferIngestBytes), int64(math.MaxInt32/128))
	return &writeBufferBudget{
		stats:     WriteBufferStats{Limit: limit, Used: workspace, Peak: workspace},
		workspace: workspace, maxBatchRows: int(maxRows),
		slotLimit: slotLimit, slotSlack: slotSlack,
	}, nil
}

// WriteBufferStats returns the current state and lifetime peak of the
// reservations, including the WAL workspace retained between batches.
func (db *DB) WriteBufferStats() WriteBufferStats {
	if db.write.budget == nil {
		return WriteBufferStats{}
	}
	db.ingest.mu.Lock()
	defer db.ingest.mu.Unlock()
	return db.write.budget.stats
}

func (b *writeBufferBudget) add(n int64) {
	b.stats.Used += n
	b.stats.Peak = max(b.stats.Peak, b.stats.Used)
}

// reserveWriteBlock 在注册新序列前为完整批预留额度。调用者持有 ingest.mu。
// 额度不足时，等待方让出队列锁，后台发布和刷出可以继续。
func (db *DB) reserveWriteBlock(n int) (*ingestBlock, error) {
	b, in := db.write.budget, &db.ingest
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
			need += b.slotSlack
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
			// 写线程发布已有块后可以提前封表，等待方未持有 write.mu。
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
	b, in := db.write.budget, &db.ingest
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
	db.write.walBuf, db.write.frame = nil, frameBuilder{}
	in := &db.ingest
	in.mu.Lock()
	for _, blk := range in.free {
		db.write.budget.stats.Used -= blk.reserved
	}
	in.free = nil
	in.mu.Unlock()
	db.returnWriteBuffer(db.write.budget.workspace)
}

func (db *DB) trimWriteWorkspace() {
	f := &db.write.frame
	retained := int64(cap(db.write.walBuf)) + int64(cap(f.sid.b)) + int64(cap(f.time.b)) +
		int64(cap(f.vals.b)) + int64(cap(f.raw.b)) + 8*int64(cap(f.mask))
	if retained > db.write.budget.workspace {
		db.write.walBuf, db.write.frame = nil, frameBuilder{}
	}
}

func (db *DB) returnWriteBuffer(n int64) {
	if n == 0 {
		return
	}
	db.ingest.mu.Lock()
	db.write.budget.stats.Used -= n
	db.ingest.cond.Broadcast()
	db.ingest.mu.Unlock()
}

func (db *DB) notifyWriteBuffer() {
	if db.write.budget != nil {
		db.ingest.mu.Lock()
		db.ingest.cond.Broadcast()
		db.ingest.mu.Unlock()
	}
}

// A commit already in flight can release the needed credit. Wait for that
// result before sealing another partially filled table. Even when a reader
// pins the committed rows, the flush worker wakes admission on completion.
func (db *DB) sealForWritePressure() {
	db.write.mu.Lock()
	defer db.write.mu.Unlock()
	db.flush.mu.Lock()
	draining := db.flush.running || len(db.flush.queue) > 0
	db.flush.mu.Unlock()
	if !draining {
		db.sealLocked()
	}
}

func (m *memtable) settleWriteBuffer() int64 {
	charge := m.writeAlloc +
		int64(len(m.bufs.dense))*bufferDenseBytes +
		int64(len(m.bufs.sparse))*bufferSparseBytes +
		int64(len(m.bufs.chunks))*bufferChunkBytes +
		int64(cap(m.pubTouched))*int64(unsafe.Sizeof((*seriesBuf)(nil)))
	delta := charge - m.writeBytes
	m.writeBytes = charge
	return delta
}

// Grow with a fixed policy wherever the write budget depends on capacity.
func appendBudgeted[T any](items []T, v T) []T {
	if len(items) == cap(items) {
		next := make([]T, len(items), max(1, 2*cap(items)))
		copy(next, items)
		items = next
	}
	return append(items, v)
}

// releaseWriteMemtable 由查询快照或刷出任务释放各自的引用。
// 最后一份引用退出时归还该表已结算的全部额度，并唤醒等待者。
func (db *DB) releaseWriteMemtable(m *memtable) {
	if m != nil && m.writeRefs.Add(-1) == 0 {
		db.returnWriteBuffer(m.writeBytes)
	}
}
