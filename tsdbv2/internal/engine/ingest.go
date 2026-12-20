package engine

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
	TS   int64
	Word uint64
}

// ingestBlock 是写线程接收的一次工作。它可以包含多个完整用户批次。
// 调用者复制完输入后移交给队列，写线程处理完才回收或复用这个块。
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

// ingest 管理调用线程到表写线程的有界队列。调用线程完成校验、解析和复制，
// 写线程按块构帧、追加日志再发布。等待准入时由条件变量释放队列锁。
// 查询捕获当前接收批号 seq，等已发布的 done 追上后才开始读。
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
func (tbl *Table) enqueue(pts []Point) error {
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		s := tbl.resolveSeries(pts[i].Tag)
		blk.pts = append(blk.pts, ingestPoint{s: s, TS: pts[i].Timestamp, Word: math.Float64bits(pts[i].Value)})
	}
	tbl.acceptBatch(blk, len(pts))
	return nil
}

func (tbl *Table) resolveSeries(tag string) *series {
	s := tbl.series.resolve(tag)
	if s == nil {
		return tbl.series.create(tag)
	}
	return s
}

// reserveBatch 成功时把持有的接入队列锁交给调用者。调用者复制整批数据，
// 最后由 acceptBatch 更新接收批号并解锁。失败时此函数已经释放锁。
func (tbl *Table) reserveBatch(n int, textBytes int64) (*ingestBlock, error) {
	in := &tbl.ingest
	in.mu.Lock()
	if tbl.write.budget != nil {
		blk, err := tbl.reserveWriteBlock(n)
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
	if blk == nil || len(blk.pts)+n > cap(blk.pts) || textBytes > 0 && blk.textBytes+textBytes > tbl.opts.MemtableBytes {
		tbl.freezeLocked()
		blk = tbl.takeBlockLocked(n)
		in.active = blk
	}
	return blk, nil
}

func (tbl *Table) acceptBatch(blk *ingestBlock, n int) {
	in := &tbl.ingest
	blk.endBatch()
	in.seq++
	in.pending += n
	if len(blk.pts) >= in.blockPoints || blk.textBytes > 0 && blk.textBytes >= tbl.opts.MemtableBytes {
		tbl.freezeLocked()
	}
	// An awake worker looks at the queue before it sleeps, so only a
	// sleeping one is signalled.
	if !in.busy {
		tbl.wakeIngestLocked()
	}
	in.mu.Unlock()
}

func (tbl *Table) wakeIngestLocked() {
	if tbl.write.budget == nil {
		tbl.ingest.cond.Signal()
	} else {
		// The condition also serves admission waiters; a single Signal
		// can wake another writer instead of the worker that can drain.
		tbl.ingest.cond.Broadcast()
	}
}

// freezeLocked moves the active block to the queue and reports whether
// there was one.
func (tbl *Table) freezeLocked() bool {
	in := &tbl.ingest
	blk := in.active
	if blk == nil || blk.batches == 0 {
		return false
	}
	in.queue = append(in.queue, blk)
	in.active = nil
	return true
}

func (tbl *Table) takeBlockLocked(n int) *ingestBlock {
	in := &tbl.ingest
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
func (tbl *Table) recycleLocked(blk *ingestBlock) {
	in := &tbl.ingest
	if tbl.write.budget != nil {
		tbl.recycleWriteBlock(blk)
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
func (tbl *Table) ingestLoop() {
	defer tbl.done.Done()
	in := &tbl.ingest
	profile := in.profile
	if profile != nil {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
	}
	for {
		in.mu.Lock()
		// What the writers left in the active block goes first: a writer
		// does not signal while the worker is awake.
		tbl.freezeLocked()
		for len(in.queue) == 0 && !in.closing && (tbl.write.budget == nil || !tbl.write.budget.pressure) {
			in.busy = false
			in.cond.Wait()
			in.busy = true
			tbl.freezeLocked()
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
				tbl.recycleLocked(blk)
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
		pressure := tbl.write.budget != nil && tbl.write.budget.pressure
		if pressure {
			tbl.write.budget.pressure = false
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
				failed = tbl.ingestBlock(blk)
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
			tbl.recycleLocked(blk)
		}
		if len(blocks) > 0 {
			in.cond.Broadcast()
		}
		in.mu.Unlock()
		if pressure {
			tbl.sealForWritePressure()
		}
		profile.endTurn()
		if failed != nil {
			tbl.fail(failed)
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
func (tbl *Table) waitIngest() error {
	in := &tbl.ingest
	in.mu.Lock()
	target := in.seq
	if tbl.freezeLocked() && !in.busy {
		tbl.wakeIngestLocked()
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
func (tbl *Table) stopIngest() error {
	in := &tbl.ingest
	in.mu.Lock()
	target := in.seq
	in.closing = true
	if in.err == nil {
		in.err = ErrClosed
	}
	if tbl.freezeLocked() && !in.busy {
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
