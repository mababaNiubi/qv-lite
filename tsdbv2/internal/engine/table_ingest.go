package engine

import (
	"math"
	"runtime"
	"sync"
)

// 本文件实现“调用方线程 → 表写线程”的有界接入队列（ingest）。
//
// 在整体写入链中的位置：
//
//	调用方线程：reserveBatch（拿锁并等空位/预算）→ 解析 tag 并复制整批点 → acceptBatch（记帧边界、按需冻结、唤醒写线程、解锁）
//	表写线程：  ingestLoop（一把搬走 queue 里的全部块并立即唤醒等待方）→ 逐块调用 ingestBlock（写 WAL + Publish）→ recycleLocked
//	查询通过独立通知等待已接收前缀；刷盘、同步仍在接入锁下冻结 active 并排干目标。
//
// 核心对象与生命周期：
//   - ingestBlock：一次交接的批容器，可打包多个完整用户批次。
//     生命周期：active（攒批）→ queue（已冻结待取）→ 写线程消费 → recycleLocked（清空回 free 或丢弃）。
//   - ingest：队列与进度协调器。单调递增的 seq（已接收批次数）和 done（已写 WAL 且已 Publish 批次数）构成读己所写屏障。
//
// 关键限制与不变量：
//   - queue 上限 maxQueued = 1（见 table.go）：因为调用方拿锁等 queue 空位放行后 len(queue) == 0，
//     所以随后 freezeLocked() 把旧 active 放进 queue 绝不会超出上限。
//   - 并发解析：tag 哈希查找与切片复制放在调用方线程，避免多个写协程争抢单核写线程。
//   - 拼帧策略：连续小批累计不超过 coalescedFrameRows(256) 行就合进同一 WAL 子帧以摊薄帧头；单批超过 256 行则独占一帧，绝不拆批。
//   - 唤醒优化：写线程每次休眠前都会再检查 active 并 freezeLocked，所以 busy=true（醒着）时调用方不必重复发信号。
//   - 关闭/失败状态：err 对外快速拒绝（含 ErrClosed）；fail 只记写线程真实错误，供 stopIngest 区分正常关闭与失败。
//
// 阅读顺序：常量与数据结构 → 生产端（enqueue / reserveBatch / acceptBatch）→ 消费端（ingestLoop / recycleLocked）→ 屏障（waitIngest / stopIngest）。

const coalescedFrameRows = 256

// ingestPoint 是传给写线程的单个点。序列指针已由调用方解析，写线程不再做哈希查找；
// 调用方在 WriteBatch 返回后可能立刻复用入参切片，因此这里必须按值复制。
type ingestPoint struct {
	s    *series
	TS   int64
	Word uint64
}

// ingestBlock 是写线程一次处理的单位，可打包多个完整用户批次。
type ingestBlock struct {
	pts       []ingestPoint
	texts     []string // 仅变长载荷表（String/Unknown/Structure）使用，与 pts 一一对应
	textBytes int64    // 准入估算的文本与切片开销（由 acceptBatch 累加），决定变长表何时换块或冻结
	frameEnds []int    // pts 中每个 WAL 子帧的结束下标（左闭右开）
	batches   int      // 本块承载的用户批次数，写线程处理完后累加到 ingest.done
	reserved  int64    // 仍归本块持有的表级内存预算（移交给内存表的部分会在 ingestBlock 结算时扣除）
}

// endBatch 在一个完整用户批次追加到 pts 后记录 WAL 子帧边界：
// 若并入上一帧后总行数仍 <= 256，则扩展上一帧；否则新开一帧，保证大批不被拆开。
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
// 除 publication 自带同步外，字段均受 mu 保护；等待队列空位、内存预算或 done 追平期间通过 cond 释放 mu。
type ingest struct {
	publication publicationProgress
	mu          sync.Mutex
	cond        *sync.Cond
	blockPoints int            // 普通块目标点数（默认 2048；启用 WriteBufferBytes 时不超过 maxBatchRows）
	maxQueued   int            // 已冻结待取块上限（当前固定为 1）
	active      *ingestBlock   // 当前正在接收新批次拼入的块
	queue       []*ingestBlock // 已冻结待写线程取走的块，队头最老
	free        []*ingestBlock // 可复用的空块池
	pending     int            // 已入队但写线程尚未处理完的点数
	seq         uint64         // 累计已接收的用户批次数
	done        uint64         // 累计已完成 WAL 追加且对读者发布的用户批次数
	err         error          // 对新写入返回的错误（写线程首个失败错误，或关表时的 ErrClosed）
	fail        error          // 仅记录写线程首个真实失败错误，不含正常关闭的 ErrClosed
	closing     bool           // true 表示不再接收新批，写线程排干 queue 后退出
	abort       bool           // 仅模拟崩溃测试使用：丢弃 queue 中未处理的块并立即退出
	busy        bool           // true 表示写线程醒着，休眠前一定会再次查看 active 并 freezeLocked
	profile     *ingestProfile // 仅写线程 CPU 周期探针测试启用
	hook        func()         // 仅测试使用：写线程取走块后、处理前调用

	// 以下 wall time 字段仅在测试开启 timing 时记录，用于统计查询被单个接入块阻塞的耗时。
	timing     bool
	blockNs    []int64
	writeNs    []int64
	writeBytes int64
	writeN     int
}

// ingestTextLimit 返回变长表单个接入块的字节软上限。
// 变长表禁用 WriteBufferBytes（见 table.go），若仅按 2048 点拼块，多个大文本批可能堵住查询延迟与 WAL 缓冲，
// 因此复用 opts.MemtableBytes 作为单个变长接入块的字节上限（与 table_wal.go 的构帧缓冲释放阈值口径一致）。
func (tbl *Table) ingestTextLimit() int64 {
	return tbl.opts.MemtableBytes
}

// -----------------------------------------------------------------------------
// 生产端：调用方线程预留块、解析 tag 并复制点、提交给接入队列
// -----------------------------------------------------------------------------

// enqueue 是浮点表 WriteBatch 的入队入口：先整批准入等待，再解析 tag 并复制点，最后提交。
// 等待发生在复制之前，保证整批要么全接收、要么全拒绝。
func (tbl *Table) enqueue(pts []Point) error {
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		s := tbl.resolveSeries(pts[i].Tag)
		blk.pts = append(blk.pts, ingestPoint{s: s, TS: pts[i].Timestamp, Word: math.Float64bits(pts[i].Value)})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

func (tbl *Table) resolveSeries(tag string) *series {
	s := tbl.series.resolve(tag)
	if s == nil {
		return tbl.series.create(tag)
	}
	return s
}

// reserveBatch 与 acceptBatch 必须成对调用，中间由调用方持有 ingest.mu：
//
//	成功返回时 ingest.mu 仍处于加锁状态，调用方把整批点追加到 blk 后立即调用 acceptBatch 更新计数并解锁；
//	失败返回时本函数已在内部释放 ingest.mu，调用方直接返回 err 即可。
//
// 两条准入路径：
//   - 启用 WriteBufferBytes（仅定长表，openTable 已把变长表强制置 0）：走 reserveWriteBlock(n) 按表级内存预算等待，textBytes 必为 0。
//   - 未启用 WriteBufferBytes：仅等 queue 有空位（len(queue) < maxQueued），再判断 active 块能否装下本批。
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
	// 等 queue 腾出空位（maxQueued=1，放行时 queue 必为空），确保下面需要换块时 freezeLocked 不会撑爆队列。
	for len(in.queue) >= in.maxQueued && in.err == nil {
		in.cond.Wait()
	}
	if err := in.err; err != nil {
		in.mu.Unlock()
		return nil, err
	}
	blk := in.active
	if tbl.needNewIngestBlock(blk, n, textBytes) {
		tbl.freezeLocked()
		blk = tbl.takeBlockLocked(n)
		in.active = blk
	}
	return blk, nil
}

// needNewIngestBlock 判断“塞入本批前”是否必须先冻结旧 active 块并换一块新的。
// 这里与 acceptBatch 里的 shouldFreezeIngestBlock 分工不同：
//   - 本函数在追加前判断（用 >），防止在持有 ingest.mu 时扩容 pts 切片或把变长块撑超软上限；
//   - shouldFreezeIngestBlock 在追加后判断（用 >=），决定这块是否已攒够、可以立刻送给写线程。
func (tbl *Table) needNewIngestBlock(blk *ingestBlock, n int, textBytes int64) bool {
	if blk == nil {
		return true
	}
	// takeBlockLocked 按 max(n, blockPoints) 预分配容量；比 cap 而非 blockPoints，
	// 既避免锁内触发切片重新分配拷贝，也保证一个用户批次绝不被拆到两个块里。
	exceedsPointCap := len(blk.pts)+n > cap(blk.pts)
	// textBytes == 0 表示定长表，跳过字节上限检查。
	exceedsTextLimit := textBytes > 0 && blk.textBytes+textBytes > tbl.ingestTextLimit()
	return exceedsPointCap || exceedsTextLimit
}

// acceptBatch 完成一次写入交接：更新子帧边界与批号、按需冻结送入 queue、唤醒写线程并释放 ingest.mu。
// textBytes 仅变长表传入本次估算字节数（定长表传 0），集中在这里累加，避免调用方在锁内手改块字段。
func (tbl *Table) acceptBatch(blk *ingestBlock, n int, textBytes int64) {
	in := &tbl.ingest
	blk.textBytes += textBytes
	blk.endBatch()
	in.pending += n
	if tbl.shouldFreezeIngestBlock(blk) {
		tbl.freezeLocked()
	}
	if !in.busy {
		tbl.wakeIngestLocked()
	}
	// 所有批边界和唤醒已就绪，写线程取块前仍需拿到同一把锁。
	in.seq++
	in.publication.accepted.Store(in.seq)
	in.mu.Unlock()
}

// shouldFreezeIngestBlock 判断“塞入本批后”当前块是否已达到目标规模，应立即冻结入队交给写线程。
// 若单批本身就超过 blockPoints 或 ingestTextLimit，会在追加完立刻命中本条件并独占一个块发走。
func (tbl *Table) shouldFreezeIngestBlock(blk *ingestBlock) bool {
	reachesPointTarget := len(blk.pts) >= tbl.ingest.blockPoints
	reachesTextLimit := blk.textBytes > 0 && blk.textBytes >= tbl.ingestTextLimit()
	return reachesPointTarget || reachesTextLimit
}

func (tbl *Table) wakeIngestLocked() {
	if tbl.write.budget == nil {
		tbl.ingest.cond.Signal()
		return
	}
	// 启用内存预算时，等待队列空位/额度的调用方与写线程共用同一个 cond；
	// 只用 Signal 可能误叫醒另一个等待额度的写协程，而真正能排干数据的写线程继续睡着。
	tbl.ingest.cond.Broadcast()
}

// freezeLocked 把有数据的 active 块移入 queue 并清空 active，返回是否确实冻结了一块。
// 必须持有 ingest.mu。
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

// -----------------------------------------------------------------------------
// 消费端：表写线程循环搬空 queue、逐块调用 ingestBlock 并回收块
// -----------------------------------------------------------------------------

// ingestLoop 是单表唯一的写线程入口。只有在 CPU 周期探针测试中才会绑定 OS 线程。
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
		// 休眠或取块前先冻结 active：因为写线程醒着（busy=true）时调用方不会发信号。
		tbl.freezeLocked()
		for len(in.queue) == 0 && !in.closing && (tbl.write.budget == nil || !tbl.write.budget.pressure) {
			in.busy = false
			in.cond.Wait()
			in.busy = true
			tbl.freezeLocked()
		}
		blocks, hook := in.queue, in.hook
		published := in.done
		in.queue = nil
		// 队列已搬空，立刻唤醒等待队列空位的调用方，让下一块解析与当前块写 WAL 并行进行。
		if len(blocks) > 0 {
			in.cond.Broadcast()
		}
		if in.abort {
			// 模拟崩溃：直接丢弃尚未处理的块，等效于进程崩溃时已入队但未落盘的点丢失。
			in.done += uint64(blockBatches(blocks))
			in.pending -= blockPoints(blocks)
			in.notifyPublicationLocked()
			for _, blk := range blocks {
				tbl.recycleLocked(blk)
			}
			in.cond.Broadcast()
			in.mu.Unlock()
			return
		}
		if len(blocks) == 0 && in.closing {
			in.mu.Unlock()
			return
		}
		// 仅在没有待结算块时用压力信号封表，拿 write.mu 前先释放 ingest.mu。
		pressure := tbl.write.budget != nil && tbl.write.budget.pressure
		if pressure {
			tbl.write.budget.pressure = false
		}
		// 从这里到本轮结束的区间用于 CPU 探针衡量一次交接围绕处理逻辑的额外开销。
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
				if failed == nil {
					published += uint64(blk.batches)
					in.publication.advance(published)
				}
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
			in.closing = true // 写线程已失败，后续待处理批直接快速失败
			in.notifyPublicationLocked()
		}
		for _, blk := range blocks {
			tbl.recycleLocked(blk)
		}
		if len(blocks) > 0 {
			// 块预留已结算。唤醒等待者重新判断额度，避免用结算前的旧信号封碎表。
			if b := tbl.write.budget; b != nil {
				b.pressure = false
			}
			in.cond.Broadcast()
		}
		in.mu.Unlock()
		if pressure && len(blocks) == 0 {
			tbl.sealForWritePressure()
		}
		profile.endTurn()
		if failed != nil {
			tbl.fail(failed)
		}
	}
}

func blockBatches(blocks []*ingestBlock) int {
	n := 0
	for _, blk := range blocks {
		n += blk.batches
	}
	return n
}

func blockPoints(blocks []*ingestBlock) int {
	n := 0
	for _, blk := range blocks {
		n += len(blk.pts)
	}
	return n
}

// recycleLocked 在写线程处理完一个块后回收或丢弃它（必须持有 ingest.mu）。
// 变长表必须 clear(blk.texts)：这些字符串已移交给内存表和查询快照，保留引用会阻止 GC 回收。
// 注意已知不对称：预算路径（recycleWriteBlock）与变长分支都会丢弃 cap > blockPoints 的一次性大块；
// 无预算的定长表分支目前未限制 cap，最多会把 2 个大块留在 free 中复用。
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

// -----------------------------------------------------------------------------
// 同步屏障：查询/刷盘/同步等前面已接收的批次发布，关闭时排干并拒收
// -----------------------------------------------------------------------------

// waitIngest 阻塞直到调用前已接收的全部批次（seq <= target）都写完 WAL 并 Publish。
// Flush、Sync 和模式变更用它冻结 active，查询使用 waitPublication。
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

// stopIngest 拒收所有新批次，并等待此前接收的批次全部处理完，供 Close 安全收尾。
// 返回值只取 in.fail（忽略正常关闭置入的 ErrClosed），区分“正常关闭”与“写线程曾出错”。
func (tbl *Table) stopIngest() error {
	in := &tbl.ingest
	in.mu.Lock()
	target := in.seq
	in.closing = true
	if in.err == nil {
		in.err = ErrClosed
		in.notifyPublicationLocked()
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
