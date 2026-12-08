package tsdbv2

import (
	"math"
	"runtime"
	"sync"
)

// Small complete API batches share a WAL frame. Larger batches keep their
// natural column boundaries and are never split, even across a rotation.
const coalescedFrameRows = 256

// ingestPoint is a point on its way to the worker: the series is resolved
// already, so the worker does no hash lookup. The points are copied,
// because a caller reuses its slice as soon as WriteBatch returns.
type ingestPoint struct {
	s    *series
	ts   int64
	word uint64
}

// ingestBlock is a run of points passed from the writers to the worker in
// one piece.
type ingestBlock struct {
	pts       []ingestPoint
	texts     []string // string tables only; parallel to pts until the worker publishes
	textBytes int64    // retained text bytes and per-point storage at admission
	frameEnds []int    // exclusive ends in pts
	batches   int      // admission acknowledgements carried by this block
	reserved  int64    // budget owned by this block, excluding bytes transferred to the table
}

func (b *ingestBlock) endBatch() {
	end := len(b.pts)
	n := len(b.frameEnds)
	start := 0
	if n > 1 {
		start = b.frameEnds[n-2]
	}
	if n > 0 && end-start <= coalescedFrameRows {
		b.frameEnds[n-1] = end
	} else {
		b.frameEnds = append(b.frameEnds, end)
	}
	b.batches++
}

// ingest is the hand-off between the writers and the worker, the part of
// v1's write path that makes its callers fast: a writer copies its batch
// into the active block and returns, and everything that costs time per
// point happens on the worker.
//
// Each block is handed to the worker in one piece. Its frames share one
// WAL write. Queries wait for all previously admitted batches to publish.
//
// The queue is bounded. A writer that would exceed it sleeps until the
// worker has taken a block, so the write path applies backpressure with
// the caller's thread idle instead of a queue that grows without bound.
type ingest struct {
	mu          sync.Mutex
	cond        *sync.Cond
	blockPoints int
	maxQueued   int
	active      *ingestBlock
	queue       []*ingestBlock // frozen, oldest first
	free        []*ingestBlock
	pending     int            // points handed over and not yet dealt with
	seq         uint64         // batches handed over so far
	done        uint64         // batches whose frame is in the WAL and whose rows are published
	err         error          // what writers and waiters get: the worker's failure, or ErrClosed
	fail        error          // the worker's first failure
	closing     bool           // no more batches are accepted; the worker exits once the queue is empty
	abort       bool           // and what is still queued is dropped, as in a crash
	busy        bool           // the worker is awake and will look at the queue before it sleeps
	profile     *ingestProfile // supplied only by worker CPU cost tests
	hook        func()         // test seam, called with blocks taken and before they are processed

	// Per-block wall times, recorded only when a test sets timing. They
	// answer how long a query can wait behind one block, which the cycles
	// cannot: they leave out the time the OS did not run the thread.
	timing     bool
	blockNs    []int64 // wall time of each hand-off block
	writeNs    []int64 // and of the WAL write at its end
	writeBytes int64
	writeN     int
}

// enqueue resolves the tags and copies pts into the active block. Like
// v1's appendPoint it runs on the caller's thread, which has time to
// spare: the worker only appends. The batch is accepted as a whole or
// refused as a whole: backpressure is waited for before anything is
// copied.
func (db *DB) enqueue(pts []Point) error {
	blk, err := db.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		s := db.resolveSeries(pts[i].Tag)
		blk.pts = append(blk.pts, ingestPoint{s: s, ts: pts[i].Timestamp, word: math.Float64bits(pts[i].Value)})
	}
	db.acceptBatch(blk, len(pts))
	return nil
}

func (db *DB) resolveSeries(tag string) *series {
	s := db.cat.resolve(tag)
	if s == nil {
		return db.cat.create(tag)
	}
	return s
}

// reserveBatch holds ingest.mu until acceptBatch publishes the owned input.
func (db *DB) reserveBatch(n int, textBytes int64) (*ingestBlock, error) {
	in := &db.ingest
	in.mu.Lock()
	if db.writeBudget != nil {
		blk, err := db.reserveWriteBlock(n)
		if err != nil {
			in.mu.Unlock()
		}
		return blk, err
	}
	for len(in.queue) >= in.maxQueued && in.err == nil {
		in.cond.Wait()
	}
	if err := in.err; err != nil {
		in.mu.Unlock()
		return nil, err
	}
	blk := in.active
	if blk == nil || len(blk.pts)+n > cap(blk.pts) || textBytes > 0 && blk.textBytes+textBytes > db.opts.MemtableBytes {
		db.freezeLocked()
		blk = db.takeBlockLocked(n)
		in.active = blk
	}
	return blk, nil
}

func (db *DB) acceptBatch(blk *ingestBlock, n int) {
	in := &db.ingest
	blk.endBatch()
	in.seq++
	in.pending += n
	if len(blk.pts) >= in.blockPoints || blk.textBytes > 0 && blk.textBytes >= db.opts.MemtableBytes {
		db.freezeLocked()
	}
	// An awake worker looks at the queue before it sleeps, so only a
	// sleeping one is signalled.
	if !in.busy {
		db.wakeIngestLocked()
	}
	in.mu.Unlock()
}

func (db *DB) wakeIngestLocked() {
	if db.writeBudget == nil {
		db.ingest.cond.Signal()
	} else {
		// The condition also serves admission waiters; a single Signal
		// can wake another writer instead of the worker that can drain.
		db.ingest.cond.Broadcast()
	}
}

// freezeLocked moves the active block to the queue and reports whether
// there was one.
func (db *DB) freezeLocked() bool {
	in := &db.ingest
	blk := in.active
	if blk == nil || blk.batches == 0 {
		return false
	}
	in.queue = append(in.queue, blk)
	in.active = nil
	return true
}

func (db *DB) takeBlockLocked(n int) *ingestBlock {
	in := &db.ingest
	if k := len(in.free) - 1; k >= 0 && cap(in.free[k].pts) >= n {
		blk := in.free[k]
		in.free[k] = nil
		in.free = in.free[:k]
		return blk
	}
	return &ingestBlock{pts: make([]ingestPoint, 0, max(n, in.blockPoints))}
}

// A recycled block may retain its small slice of headers, but must release
// every string. The memtable now owns those values for its query snapshots.
func (db *DB) recycleLocked(blk *ingestBlock) {
	in := &db.ingest
	if db.writeBudget != nil {
		db.recycleWriteBlock(blk)
		return
	}
	if len(blk.texts) > 0 {
		clear(blk.texts)
		if cap(blk.texts) > in.blockPoints || cap(blk.pts) > in.blockPoints {
			return
		}
		blk.texts, blk.textBytes = blk.texts[:0], 0
	}
	blk.pts, blk.frameEnds, blk.batches = blk.pts[:0], blk.frameEnds[:0], 0
	if len(in.free) < 2 {
		in.free = append(in.free, blk)
	}
}

func blockBatches(blocks []*ingestBlock) int {
	n := 0
	for _, blk := range blocks {
		n += blk.batches
	}
	return n
}

// ingestLoop is the worker. Only the CPU cost tests pin its OS thread.
func (db *DB) ingestLoop() {
	defer db.done.Done()
	in := &db.ingest
	profile := in.profile
	if profile != nil {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
	}
	for {
		in.mu.Lock()
		// What the writers left in the active block goes first: a writer
		// does not signal while the worker is awake.
		db.freezeLocked()
		for len(in.queue) == 0 && !in.closing && (db.writeBudget == nil || !db.writeBudget.pressure) {
			in.busy = false
			in.cond.Wait()
			in.busy = true
			db.freezeLocked()
		}
		blocks, hook := in.queue, in.hook
		in.queue = nil
		// The queue has room again: writers waiting for it may hand over
		// the next block while this one is being worked on.
		if len(blocks) > 0 {
			in.cond.Broadcast()
		}
		if in.abort {
			// A crash with work still queued: those points are lost the
			// way an accepted point is lost when a process dies.
			in.done += uint64(blockBatches(blocks))
			in.pending -= blockPoints(blocks)
			for _, blk := range blocks {
				db.recycleLocked(blk)
			}
			in.cond.Broadcast()
			in.mu.Unlock()
			return
		}
		if len(blocks) == 0 && in.closing {
			// Closing, and nothing left to do.
			in.mu.Unlock()
			return
		}
		pressure := db.writeBudget != nil && db.writeBudget.pressure
		if pressure {
			db.writeBudget.pressure = false
		}
		// The worker is awake and holds blocks: from here to the end of the
		// iteration is what a hand-off costs around the block itself.
		profile.beginTurn()
		in.mu.Unlock()
		if hook != nil {
			hook()
		}

		profile.beginWork()
		var wall0 int64
		if in.timing {
			wall0 = monotonicNanos()
		}
		var failed error
		points := 0
		for _, blk := range blocks {
			points += len(blk.pts)
			if failed == nil {
				failed = db.ingestBlock(blk)
			}
		}
		profile.endWork()
		if in.timing {
			in.mu.Lock()
			in.blockNs = append(in.blockNs, monotonicNanos()-wall0)
			in.mu.Unlock()
		}

		in.mu.Lock()
		in.done += uint64(blockBatches(blocks))
		in.pending -= points
		if failed != nil {
			if in.fail == nil {
				in.fail = failed
			}
			if in.err == nil {
				in.err = failed
			}
			in.closing = true // nothing more is ingested; the rest fails fast
		}
		for _, blk := range blocks {
			db.recycleLocked(blk)
		}
		if len(blocks) > 0 {
			in.cond.Broadcast()
		}
		in.mu.Unlock()
		if pressure {
			db.sealForWritePressure()
		}
		profile.endTurn()
		if failed != nil {
			db.fail(failed)
		}
	}
}

func blockPoints(blocks []*ingestBlock) int {
	n := 0
	for _, blk := range blocks {
		n += len(blk.pts)
	}
	return n
}

// waitIngest returns once every batch handed over before the call has its
// frame in the WAL and its rows published. Queries wait here to read their
// own writes; Flush, Sync and Close wait here to see everything so far.
func (db *DB) waitIngest() error {
	in := &db.ingest
	in.mu.Lock()
	target := in.seq
	if db.freezeLocked() && !in.busy {
		db.wakeIngestLocked()
	}
	for in.done < target && in.fail == nil {
		in.cond.Wait()
	}
	err := in.err
	in.mu.Unlock()
	return err
}

// stopIngest refuses new batches and waits until the worker has dealt with
// every batch handed over before, so that Close commits all of them and
// none after.
func (db *DB) stopIngest() error {
	in := &db.ingest
	in.mu.Lock()
	target := in.seq
	in.closing = true
	if in.err == nil {
		in.err = ErrClosed
	}
	if db.freezeLocked() && !in.busy {
		in.cond.Signal()
	}
	in.cond.Broadcast()
	for in.done < target && in.fail == nil {
		in.cond.Wait()
	}
	in.cond.Broadcast()
	err := in.fail
	in.mu.Unlock()
	return err
}
