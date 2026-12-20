package engine

import (
	"errors"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// 本文件实现“表级写内存预算”（Options.WriteBufferBytes，仅定长表 Float/Int/Bool 生效）。
// 注意与 database_journal.go 的“库级共享 WAL 占盘预算”（Options.WALBudgetBytes）区分。
//
// 核心机制：
//   - 预留计入：行本身 + 暂存工作区 + 新接入块预留 + 一块未填满槽位块的余量 slotSlack，防止高基数短序列超发。
//   - 压力封表：额度不足时置 pressure=true 唤醒写线程；若后台已有刷盘正在跑或排队，不再提前封碎表，等其释放额度。
//   - 额度归还：内存表只有在【刷盘结束且最后一个旧查询快照释放】后（writeRefs 归零）才真正归还额度并 Broadcast 唤醒等待者。
var (
	ErrWriteBufferOptions = errors.New("tsdbv2: write-buffer budget requires at least 64 KiB")
	ErrWriteBatchTooLarge = errors.New("tsdbv2: batch exceeds write-buffer capacity")
	ErrWALFrameTooLarge   = wal.ErrFrameTooLarge
)

const (
	// Ingest and frame construction retain a copy separate from the table.
	// WAL scratch may grow across columns transiently, then is trimmed
	// back to the fixed workspace before giving the block credit back.
	bufferTransientBytes = int64(256)
	bufferIngestBytes    = int64(32) // point and batch boundary capacity
	bufferRowReservation = memtable.ReservationPerRow + bufferTransientBytes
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
	slotLimit := int(min(limit/4096, memtable.ChunkSlots))
	slotSlack := int64(slotLimit-1) * memtable.SlotBytes
	maxRows := min((limit-workspace-walReaderWorkspace-slotSlack)/(bufferRowReservation+bufferIngestBytes), int64(math.MaxInt32/128))
	return &writeBufferBudget{
		stats:     WriteBufferStats{Limit: limit, Used: workspace, Peak: workspace},
		workspace: workspace, maxBatchRows: int(maxRows),
		slotLimit: slotLimit, slotSlack: slotSlack,
	}, nil
}

// WriteBufferStats returns the current state and lifetime peak of the
// reservations, including the WAL workspace retained between batches.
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

// reserveWriteBlock 在注册新序列前为完整批预留额度。调用者持有 ingest.mu。
// 额度不足时，等待方让出队列锁，后台发布和刷出可以继续。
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

func (tbl *Table) trimWriteWorkspace() {
	f := &tbl.write.frame
	retained := int64(cap(tbl.write.walBuf)) + int64(cap(f.sid.b)) + int64(cap(f.time.b)) +
		int64(cap(f.vals.b)) + int64(cap(f.raw.b)) + 8*int64(cap(f.mask))
	if retained > tbl.write.budget.workspace {
		tbl.write.walBuf, tbl.write.frame = nil, frameBuilder{}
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

// A commit already in flight can release the needed credit. Wait for that
// result before sealing another partially filled table. Even when a reader
// pins the committed rows, the flush worker wakes admission on completion.
func (tbl *Table) sealForWritePressure() {
	tbl.write.mu.Lock()
	defer tbl.write.mu.Unlock()
	tbl.flush.mu.Lock()
	draining := tbl.flush.running || len(tbl.flush.queue) > 0
	tbl.flush.mu.Unlock()
	if !draining {
		tbl.sealLocked()
	}
}

// releaseWriteMemtable 由查询快照或刷出任务释放各自的引用。
// 最后一份引用退出时归还该表已结算的全部额度，并唤醒等待者。
func (tbl *Table) releaseWriteMemtable(m *tableBuffer) {
	if m != nil {
		tbl.returnWriteBuffer(m.Release())
	}
}
