package engine

import (
	"errors"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/internal/memtable"
	"github.com/mababaNiubi/qv-lite/internal/wal"
)

// 本文件实现“表级写内存预算”（Options.WriteBufferBytes）。
// 注意与 database_journal.go 的“库级共享 WAL 盘预算”（Options.WALBudgetBytes）完全独立：
//   - WriteBufferBytes 管单表内存占用，仅定长表（Float/Int/Bool）生效，openTable 会把变长表强制置 0；
//   - WALBudgetBytes 管整个库 wal/ 目录的磁盘占用，对所有表生效。
//
// 额度生命周期（全部在 ingest.mu 下加减，通过 ingest.cond 唤醒等待者）：
//  1. 建表时扣除固定 WAL 工作区 workspace（占预算 1/16，上限 512 KiB）。
//  2. reserveWriteBlock 为整批预留：行预留 + 若需新块再加一块未满槽位余量 slotSlack 和新切片开销。
//  3. ingestBlock 处理完后调用 m.Settle()，把已落入内存表行/槽位的额度从接入块划转到内存表名下；
//     接入块只退回多余部分（未使用的预留），并把膨胀的 WAL 工作区裁回 workspace。
//  4. 封存后归还未用的增长预留；刷盘完成且最后一个旧查询快照退出（writeRefs 归零）时归还剩余额度。
//  5. 关表时 closeWriteBuffer 释放空闲块与固定 workspace。
//
// 关键限制与不变量：
//   - 预算下限 64 KiB；小预算按 limit/4096 缩小槽位块上限 slotLimit，防止 slotSlack 吃光全部准入额度。
//   - 压力封表：额度不足时置 pressure=true 唤醒写线程；写线程在释放 ingest.mu 后才调 sealForWritePressure()
//     （严守锁顺序），并且若刷盘队列已在跑或排队，就不再提前封碎表，等在途刷盘释放额度。
//   - 写线程处理完块和释放额度都 Broadcast 同一个 ingest.cond，避免 Signal 误叫醒另一个等待写协程而饿死写线程。

var (
	ErrWriteBufferOptions = errors.New("tsdbv2: write-buffer budget requires at least 64 KiB")
	ErrWriteBatchTooLarge = errors.New("tsdbv2: batch exceeds write-buffer capacity")
	ErrWALFrameTooLarge   = wal.ErrFrameTooLarge
)

const (
	// 接入队列与 WAL 构帧在内存表之外另占一份临时副本；
	// WAL 工作区允许在单块跨列时临时膨胀，块结算后裁回固定 workspace 再退还块额度。
	bufferTransientBytes = int64(256)
	bufferIngestBytes    = int64(32) // 每个 ingestPoint 与 frameEnds 下标槽位的预留开销
	bufferRowReservation = memtable.ReservationPerRow + bufferTransientBytes
	walReaderWorkspace   = 8 << 10
)

// WriteBufferStats 统计表级写内存预算的当前预留与历史峰值。Limit 为 0 表示未启用。
type WriteBufferStats struct {
	Limit, Used, Peak int64
	Waiting           int
}

type writeBufferBudget struct {
	stats        WriteBufferStats
	workspace    int64 // 固定保留的 WAL 构帧工作区
	maxBatchRows int   // 单个合法批次最多允许的行数（超过永远装不进预算）
	slotLimit    int   // 每个 memtable 槽位块的槽数上限
	slotSlack    int64 // 一块尚未填满的尾部槽位块预留余量，防高基数短序列超发
	pressure     bool  // 等待方已遇到额度不足，提醒写线程在释放 ingest.mu 后检查封表
}

func newWriteBufferBudget(limit int64) (*writeBufferBudget, error) {
	if limit == 0 {
		return nil, nil
	}
	if limit < 64<<10 {
		return nil, ErrWriteBufferOptions
	}
	workspace := min(limit/16, 512<<10)
	// 首点槽与多点小数组各最多留一个未满尾块。小预算同步缩小两种块。
	slotLimit := int(min(limit/4096, memtable.ChunkSlots))
	slotSlack := int64(slotLimit-1) * (memtable.SlotBytes + memtable.SmallBytes)
	maxRows := min((limit-workspace-walReaderWorkspace-slotSlack)/(bufferRowReservation+bufferIngestBytes), int64(math.MaxInt32/128))
	return &writeBufferBudget{
		stats:     WriteBufferStats{Limit: limit, Used: workspace, Peak: workspace},
		workspace: workspace, maxBatchRows: int(maxRows),
		slotLimit: slotLimit, slotSlack: slotSlack,
	}, nil
}

// WriteBufferStats 返回表级写内存预算当前预留与历史峰值（含固定保留的 WAL 工作区）。
func (tbl *Table) WriteBufferStats() WriteBufferStats {
	if tbl.write.budget == nil {
		return WriteBufferStats{}
	}
	tbl.ingest.mu.Lock()
	defer tbl.ingest.mu.Unlock()
	return tbl.write.budget.stats
}

func (b *writeBufferBudget) add(n int64) {
	b.stats.Used += n
	b.stats.Peak = max(b.stats.Peak, b.stats.Used)
}

// -----------------------------------------------------------------------------
// 准入与预留：调用方持有 ingest.mu
// -----------------------------------------------------------------------------

// reserveWriteBlock 在解析 tag 和注册新序列前为整批预留额度。
// 调用方已持有 ingest.mu；额度不足或队列满时通过 cond.Wait 暂时让出锁，使后台发布与刷盘能继续释放额度。
func (tbl *Table) reserveWriteBlock(n int) (*ingestBlock, error) {
	b, in := tbl.write.budget, &tbl.ingest
	if n > b.maxBatchRows {
		return nil, fmt.Errorf("%w: %d rows, maximum %d", ErrWriteBatchTooLarge, n, b.maxBatchRows)
	}
	for {
		if in.err != nil {
			return nil, in.err
		}
		if err := tbl.err(); err != nil {
			return nil, err
		}
		blk := in.active
		needNewBlock := blk == nil || n > cap(blk.pts)-len(blk.pts)
		capacity := max(n, in.blockPoints)
		var spare *ingestBlock
		if needNewBlock {
			spare = tbl.takeReusableWriteBlockLocked(n)
		}
		need := b.estimateBlockNeed(n, capacity, needNewBlock, spare != nil)
		// queue 未满且预算够用时一次性完成换块与记账。
		if need <= b.stats.Limit-b.stats.Used && len(in.queue) < in.maxQueued {
			if needNewBlock {
				tbl.freezeLocked()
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
		tbl.waitForWriteBudgetLocked(need > b.stats.Limit-b.stats.Used)
	}
}

// takeReusableWriteBlockLocked 检查单槽空闲池 in.free 里的块是否装得下 n 行。
// 若装不下则立刻丢弃并退回该空闲块保留的切片额度，避免旧小块挡住当前大批。
func (tbl *Table) takeReusableWriteBlockLocked(n int) *ingestBlock {
	b, in := tbl.write.budget, &tbl.ingest
	if len(in.free) == 0 {
		return nil
	}
	spare := in.free[0]
	if cap(spare.pts) < n {
		b.stats.Used -= spare.reserved
		in.free[0] = nil
		in.free = in.free[:0]
		return nil
	}
	return spare
}

// estimateBlockNeed 计算本次准入还需要额外预留多少字节。
// 新开一块时多收 slotSlack；若无法复用空闲块，还需计入新分配 pts/frameEnds 切片的开销。
func (b *writeBufferBudget) estimateBlockNeed(n, capacity int, needNewBlock, reuseSpare bool) int64 {
	need := int64(n) * bufferRowReservation
	if needNewBlock {
		need += b.slotSlack
		if !reuseSpare {
			need += int64(capacity) * bufferIngestBytes
		}
	}
	return need
}

// waitForWriteBudgetLocked 在额度不足或队列满时休眠等待。
// 若是额度不足，顺带置 pressure=true 唤醒写线程，让它在释放 ingest.mu 后有机会提前封表。
func (tbl *Table) waitForWriteBudgetLocked(outOfBudget bool) {
	b, in := tbl.write.budget, &tbl.ingest
	if !outOfBudget {
		tbl.progress.queue.wait(in.cond)
		return
	}
	if !b.pressure {
		b.pressure = true
		in.cond.Broadcast()
	}
	b.stats.Waiting++
	tbl.progress.memory.wait(in.cond)
	b.stats.Waiting--
}

// -----------------------------------------------------------------------------
// 结算、回收、压力封表与关闭归还
// -----------------------------------------------------------------------------

// recycleWriteBlock 在写线程处理完接入块后归还未移交给内存表的预留额度（必须持有 ingest.mu）。
// 仅保留 1 个常规大小（cap <= blockPoints）的空闲块；保留期间其底层切片额度仍计入 Used。
func (tbl *Table) recycleWriteBlock(blk *ingestBlock) {
	b, in := tbl.write.budget, &tbl.ingest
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

// trimWriteWorkspace 在单个块结算后检查 WAL 构帧缓冲是否膨胀超出固定 workspace，超则直接丢弃重建。
func (tbl *Table) trimWriteWorkspace() {
	f := &tbl.write.frame
	retained := int64(cap(tbl.write.walBuf)) + int64(cap(f.sid.b)) + int64(cap(f.time.b)) +
		int64(cap(f.vals.b)) + int64(cap(f.raw.b)) + 8*int64(cap(f.mask))
	if retained > tbl.write.budget.workspace {
		tbl.write.walBuf, tbl.write.frame = nil, frameBuilder{}
	}
}

// sealForWritePressure 在写线程释放 ingest.mu 后被调用，用于缓解写内存预算不足。
// 若已有刷盘任务在运行或排队，就不再额外封碎表，等在途提交完成释放额度。
func (tbl *Table) sealForWritePressure() {
	tbl.write.mu.Lock()
	defer tbl.write.mu.Unlock()
	tbl.flush.mu.Lock()
	draining := tbl.flush.running || len(tbl.flush.queue) > 0
	tbl.flush.mu.Unlock()
	if !draining {
		tbl.sealLocked(sealMemory)
	}
}

// releaseWriteMemtable 由刷盘任务或查询快照释放各自引用。
// 只有最后一份引用退出（m.Release() 返回非 0 结算值）时，才归还剩余内存表额度并唤醒等待方。
func (tbl *Table) releaseWriteMemtable(m *tableBuffer) {
	if m != nil {
		tbl.returnWriteBuffer(m.Release())
	}
}

func (tbl *Table) returnWriteBuffer(n int64) {
	if n == 0 {
		return
	}
	tbl.ingest.mu.Lock()
	tbl.write.budget.stats.Used -= n
	tbl.ingest.cond.Broadcast()
	tbl.ingest.mu.Unlock()
}

func (tbl *Table) notifyWriteBuffer() {
	if tbl.write.budget != nil {
		tbl.ingest.mu.Lock()
		tbl.ingest.cond.Broadcast()
		tbl.ingest.mu.Unlock()
	}
}

func (tbl *Table) closeWriteBuffer() {
	tbl.write.walBuf, tbl.write.frame = nil, frameBuilder{}
	in := &tbl.ingest
	in.mu.Lock()
	for _, blk := range in.free {
		tbl.write.budget.stats.Used -= blk.reserved
	}
	in.free = nil
	in.mu.Unlock()
	tbl.returnWriteBuffer(tbl.write.budget.workspace)
}
