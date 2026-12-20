package engine

import (
	"math"
	"runtime"
	"sync"
)

// 本文件实现“调用方 → 表写线程”的有界接入队列（ingest）：
//
//	调用方：reserveBatch（拿 ingest.mu 并等队列空位/表内存预算）→ 解析 tag 并复制点 → acceptBatch（递增 seq、满阈值冻结入队、唤醒写线程、解锁）
//	写线程：ingestLoop 醒来后一把搬走队列中全部冻结块并立即 Broadcast 腾出空位 → 逐块调 ingestBlock → 更新 done 并唤醒 waitIngest
//
// 关键设计：
//  1. 为什么把 tag 哈希解析与切片复制放在调用方线程？多协程并发写时可并行做哈希查找，避免卡住单核写线程。
//  2. 为什么 coalescedFrameRows = 256？连续的小批只要累计不超过 256 行就合进同一 WAL 子帧以摊薄帧头，大批则绝不拆批。
//  3. 为什么用 busy 标志？写线程每次休眠前都会再看一次 active 块并 freezeLocked，因此写线程醒着时调用方无需重复 Signal。
//  4. 为什么查询要先 waitIngest()？接收入队时 seq 已递增，但写线程尚未写 WAL 和 Publish；等 done >= target 才能读到自己的写入。
const coalescedFrameRows = 256

// ingestPoint 是传给写线程的单个点：序列指针已解析好，写线程不再做哈希查找。
// 调用方在 WriteBatch 返回后可能立即复用切片，因此这里必须复制数值。
type ingestPoint struct {
	s    *series
	TS   int64
	Word uint64
}

// ingestBlock 是写线程一次处理的单位，可打包多个完整用户批次。
type ingestBlock struct {
	pts       []ingestPoint
	texts     []string // 仅变长载荷表（String/Unknown/Structure）使用，与 pts 一一对应
	textBytes int64    // 准入时估算的文本字节与每点切片开销，决定是否允许继续拼批
	frameEnds []int    // pts 中每个 WAL 子帧的结束下标（左闭右开）
	batches   int      // 本块承载的用户批次确认数（处理完后累加到 ingest.done）
	reserved  int64    // 仍归本块持有的表级内存预算（已移交内存表的部分会扣掉）
}

// endBatch 在一个完整用户批次追加完 pts 后记录帧边界：
// 若并入上一个子帧后总行数仍 <= 256，则扩展上一帧；否则新开一帧，保证大批绝不被拆开。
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

// ingest 管理调用线程到表写线程的有界交接队列。
// 等待准入或发布时通过 cond 释放 mu；seq 与 done 单调递增构成查询的读己所写屏障。
type ingest struct {
	mu          sync.Mutex
	cond        *sync.Cond
	blockPoints int
	maxQueued   int
	active      *ingestBlock
	queue       []*ingestBlock // 已冻结待写线程取走的块，队头最老
	free        []*ingestBlock
	pending     int            // 已入队但尚未处理完的点数
	seq         uint64         // 累计已接收的用户批次数
	done        uint64         // 已完成 WAL 追加且对读者发布的用户批次数
	err         error          // 对外返回错误（写线程首个失败或 ErrClosed）
	fail        error          // 写线程首个失败错误
	closing     bool           // 不再接收新批；写线程排干队列后退出
	abort       bool           // 模拟崩溃：直接丢弃队列里未处理的块
	busy        bool           // true 表示写线程醒着，休眠前一定会再次检查队列
	profile     *ingestProfile // 仅写线程 CPU 周期探针测试启用
	hook        func()         // 测试钩子：取走块后、处理前调用

	// 以下 wall time 字段仅在测试开启 timing 时记录，用于衡量查询被单个接入块阻塞的墙钟耗时。
	timing     bool
	blockNs    []int64
	writeNs    []int64
	writeBytes int64
	writeN     int
}

// enqueue 在调用方线程解析 tag 并整批复制进当前 active 接入块。
// 背压等待发生在复制之前，保证整批要么全接收要么全拒绝。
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

// reserveBatch 成功时把已加锁的 ingest.mu 一并交给调用方；
// 调用方复制完整批后调用 acceptBatch 更新批号并解锁。失败时函数内部已释放锁。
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
