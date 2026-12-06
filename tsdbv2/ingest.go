package tsdbv2

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// Small complete API batches share a WAL frame. Larger batches keep their
// natural column boundaries and are never split, even across a rotation.
const coalescedFrameRows = 256

// ingestPoint is a point on its way to the worker: the series is resolved
// already, so the worker does no hash lookup. The points are copied,
// because a caller reuses its slice as soon as WriteBatch returns.
type ingestPoint struct {
	s   *series
	ts  int64
	val float64
}

// ingestBlock is a run of points passed from the writers to the worker in
// one piece.
type ingestBlock struct {
	pts       []ingestPoint
	frameEnds []int // exclusive ends in pts
	batches   int   // admission acknowledgements carried by this block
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
// Blocks, not batches, are the unit of hand-off, and one block is one WAL
// write. That is the trade-off D7 of the design describes: a large block
// writes less often, and a query that reads its own writes waits for the
// blocks queued before it.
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
	pending     int    // points handed over and not yet dealt with
	seq         uint64 // batches handed over so far
	done        uint64 // batches whose frame is in the WAL and whose rows are published
	err         error  // what writers and waiters get: the worker's failure, or ErrClosed
	fail        error  // the worker's first failure
	closing     bool   // no more batches are accepted; the worker exits once the queue is empty
	abort       bool   // and what is still queued is dropped, as in a crash
	busy        bool   // the worker is awake and will look at the queue before it sleeps
	cpuNanos    atomic.Int64
	cpuCycles   atomic.Uint64 // the same in processor cycles, which are not booked in steps
	// Where the worker's cycles went, for the cost tests: the per-point
	// loop of a block, the drain at its end, the rest of the block, and
	// everything the worker does around the blocks.
	loopCycles  atomic.Uint64
	drainCycles atomic.Uint64
	wrapCycles  atomic.Uint64
	hook        func() // test seam, called with blocks taken and before they are processed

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
	in := &db.ingest
	in.mu.Lock()
	for len(in.queue) >= in.maxQueued && in.err == nil {
		in.cond.Wait()
	}
	if err := in.err; err != nil {
		in.mu.Unlock()
		return err
	}
	blk := in.active
	if blk == nil || len(blk.pts)+len(pts) > cap(blk.pts) {
		db.freezeLocked()
		blk = db.takeBlockLocked(len(pts))
		in.active = blk
	}
	for i := range pts {
		s := db.cat.resolve(pts[i].Tag)
		if s == nil {
			s = db.cat.create(pts[i].Tag)
		}
		blk.pts = append(blk.pts, ingestPoint{s: s, ts: pts[i].Timestamp, val: pts[i].Value})
	}
	blk.endBatch()
	in.seq++
	in.pending += len(pts)
	if len(blk.pts) >= in.blockPoints {
		db.freezeLocked()
	}
	// An awake worker looks at the queue before it sleeps, so only a
	// sleeping one is signalled.
	if !in.busy {
		in.cond.Signal()
	}
	in.mu.Unlock()
	return nil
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

// recycleLocked puts a processed block back. Its points only name series
// the catalog owns, so there is nothing to clear.
func (db *DB) recycleLocked(blk *ingestBlock) {
	in := &db.ingest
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

// ingestLoop is the worker. It is locked to one OS thread so that the cost
// tests can read the CPU time it uses.
func (db *DB) ingestLoop() {
	defer db.done.Done()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	in := &db.ingest
	for {
		in.mu.Lock()
		// What the writers left in the active block goes first: a writer
		// does not signal while the worker is awake.
		db.freezeLocked()
		for len(in.queue) == 0 && !in.closing {
			in.busy = false
			in.cond.Wait()
			in.busy = true
			db.freezeLocked()
		}
		blocks, hook := in.queue, in.hook
		in.queue = nil
		// The queue has room again: writers waiting for it may hand over
		// the next block while this one is being worked on.
		in.cond.Broadcast()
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
		if len(blocks) == 0 {
			// Closing, and nothing left to do.
			in.mu.Unlock()
			return
		}
		// The worker is awake and holds blocks: from here to the end of the
		// iteration is what a hand-off costs around the block itself.
		iter0 := threadCycles()
		in.mu.Unlock()
		if hook != nil {
			hook()
		}

		cpu0, cyc0 := threadCPUNanos(), threadCycles()
		wall0 := monotonicNanos()
		var failed error
		points := 0
		for _, blk := range blocks {
			points += len(blk.pts)
			if failed == nil {
				failed = db.ingestBlock(blk)
			}
		}
		worked := threadCycles() - cyc0
		if in.timing {
			in.mu.Lock()
			in.blockNs = append(in.blockNs, monotonicNanos()-wall0)
			in.mu.Unlock()
		}
		in.cpuNanos.Add(threadCPUNanos() - cpu0)
		in.cpuCycles.Add(worked)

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
		in.cond.Broadcast()
		in.mu.Unlock()
		in.wrapCycles.Add(threadCycles() - iter0 - worked)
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
		in.cond.Signal()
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
	for in.done < target && in.fail == nil {
		in.cond.Wait()
	}
	in.cond.Broadcast()
	err := in.fail
	in.mu.Unlock()
	return err
}
