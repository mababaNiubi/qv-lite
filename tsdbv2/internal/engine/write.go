package engine

import (
	"math"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// tableWrite 持有活动内存表及其 WAL 编码工作区。
// 打开时由恢复流程独占。启动后，写线程持有 mu 追加及发布，封表也使用同一把锁。
type tableWrite struct {
	mu     sync.Mutex
	active *tableBuffer

	walBuf  []byte
	frame   frameBuilder
	precMul float64 // 10 的精度次幂，0 表示保持原值

	budget *writeBufferBudget // 额度在接入队列的锁下结算
}

func (tbl *Table) Write(tag string, ts int64, val float64) error {
	return tbl.WriteBatch([]Point{{Tag: tag, Timestamp: ts, Value: val}})
}

// WriteBatch 校验并接收整批。成功返回时数据已经进入队列。
// 写线程追加这批所属的 WAL 帧后才发布内存行。查询、Flush 和 Sync
// 会等待此前接收的批次完成发布，并报告写线程的错误。
func (tbl *Table) WriteBatch(pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	if limit > 0 {
		for i := range pts {
			if pts[i].Timestamp < limit {
				return ErrExpired
			}
		}
	}
	for i := range pts {
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(pts[i].Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
	}
	return tbl.enqueue(pts)
}

// waitWALBudget 在接收前等库级 WAL 回到可写水位。等待方尚未占用表锁，
// 既有批次和触发回收的刷出仍能继续。
func (tbl *Table) waitWALBudget() error {
	return tbl.owner.journal.admit()
}

// writeCutoff 固定本次校验使用的时间下界，整批使用同一个值。
func (tbl *Table) writeCutoff() int64 {
	limit := tbl.view.current.Load().expireBefore
	if tbl.opts.Retention > 0 {
		limit = max(limit, tbl.now()-int64(tbl.opts.Retention))
	}
	return limit
}

// ingestBlock 由写线程执行。持有 write.mu，把追加行、构帧、发布和封表
// 放在同一个写入块的边界上，避免封表切开一个待发布的批次。
func (tbl *Table) ingestBlock(blk *ingestBlock) error {
	if err := tbl.err(); err != nil {
		return err
	}
	tbl.write.mu.Lock()
	defer tbl.write.mu.Unlock()
	m := tbl.write.active
	m.BeginBlock()
	profile := tbl.ingest.profile
	var cycleStart uint64
	if profile != nil {
		cycleStart = threadCycles()
	}
	start := 0
	for _, end := range blk.frameEnds {
		if len(blk.texts) > 0 {
			tbl.appendPayloadBatch(m, blk.pts[start:end], blk.texts[start:end])
		} else {
			tbl.appendBatch(m, blk.pts[start:end])
		}
		start = end
	}
	if profile != nil {
		now := threadCycles()
		profile.loopCycles.Add(now - cycleStart)
		cycleStart = now
	}

	err := tbl.appendWALAndPublish(m)
	if tbl.write.budget != nil {
		// 行和槽位由内存表接管。块只归还尚未移交的预留。
		blk.reserved -= m.Settle()
		tbl.trimWriteWorkspace()
	}
	if profile != nil {
		profile.drainCycles.Add(threadCycles() - cycleStart)
	}
	if err != nil {
		return err
	}
	if m.Bytes >= tbl.opts.MemtableBytes {
		tbl.sealLocked()
	}
	return tbl.err()
}

// appendBatch appends one frame of complete client batches to m:
// one pass over the points, each adding a row to the memtable and its
// series delta, time and value to the frame. It returns the block's list
// of touched series, grown by the series of this batch.
func (tbl *Table) appendBatch(m *tableBuffer, pts []ingestPoint) {
	if tbl.kind != columncodec.Float64 {
		tbl.appendScalarBatch(m, pts)
		return
	}
	mul := tbl.write.precMul
	// The existing float WAL has scale codes 0–7. Higher precision uses
	// the normalized float bits in its raw section, including on replay.
	walScaleFits := tbl.opts.FloatPrecision <= maxScale
	f := &tbl.write.frame
	f.reset(pts[0].TS, len(pts))

	for i := range pts {
		p := &pts[i]
		v, n, scaled := roundValue(math.Float64frombits(p.Word), mul)
		m.Append(&p.s.Series, floatRow(p.TS, v), !tbl.noBufCache)
		f.add(p.s.ID, p.TS, scaled && walScaleFits, n, v)
	}
	tbl.write.walBuf = f.finishBlockFrame(tbl.write.walBuf, tbl.opts.FloatPrecision)
	m.Rows += len(pts)
	m.Bytes += int64(len(pts)) * 16

}

// appendWALAndPublish 将一个块的帧一起追加到 WAL，成功后发布这个块修改的序列。
// 写线程在追加与发布之间独占工作区。每个序列只发布一次前缀，保留批次原子性。
func (tbl *Table) appendWALAndPublish(m *tableBuffer) error {
	if len(tbl.write.walBuf) == 0 {
		return nil
	}
	if err := tbl.appendWALBlock(m.Touched()); err != nil {
		return err
	}
	if len(m.Touched()) > 0 {
		m.Publish()
	}
	tbl.write.walBuf = tbl.write.walBuf[:0]
	return nil
}
