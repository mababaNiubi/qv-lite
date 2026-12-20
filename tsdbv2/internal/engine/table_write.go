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

// 本文件串联浮点表写入主流程（详细队列交接见 table_ingest.go，WAL 块封装见 table_wal.go）：
//
//	调用方线程：Write/WriteBatch → waitWALBudget(库级盘预算) → 过期/负时间/tag长度校验 → enqueue(解析 tag 并复制到接入块)
//	表写线程：  ingestBlock → BeginBlock → 逐帧 appendBatch(写 wrows 未发布区 + 编 WAL 帧) → appendWALAndPublish(写 WAL 后一次性 Publish) → 按需 sealLocked
//
// 核心设计：
//   - 返回 nil 只表示已入队，不表示已写入 WAL 或已可见；查询/Flush/Sync 会先 waitIngest() 等前面接收的批次发布。
//   - 先写 WAL 成功再调 Publish()，确保 WAL 失败的批次永远不会对读者可见。
//   - 小数精度舍入放在写线程而不是调用线程，减少调用方临时切片分配；精度 8–19 超过 WAL scale 字段上限(7)，
//     因此先把舍入后的 float64 位原样放入 raw 区，保证重放结果逐位一致。

// Write 是 WriteBatch 的单点便利入口。
func (tbl *Table) Write(tag string, ts int64, val float64) error {
	return tbl.WriteBatch([]Point{{Tag: tag, Timestamp: ts, Value: val}})
}

// WriteBatch 整批校验并接收数据。成功返回时数据已进入接入队列，
// 需等写线程追加所属 WAL 块并调用 Publish 后才对查询可见。
func (tbl *Table) WriteBatch(pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	// 先过库级 WAL 预算准入：此时尚未持有任何表锁，避免堵住负责释放日志的刷盘任务。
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

// waitWALBudget 在入队前等待库级共享 WAL 回到可写水位。
func (tbl *Table) waitWALBudget() error {
	return tbl.owner.journal.admit()
}

// writeCutoff 固定本次整批校验使用的时间下界（取 MANIFEST 过期线与当前 Retention 的较大值）。
func (tbl *Table) writeCutoff() int64 {
	limit := tbl.view.current.Load().expireBefore
	if tbl.opts.Retention > 0 {
		limit = max(limit, tbl.now()-int64(tbl.opts.Retention))
	}
	return limit
}

// ingestBlock 由表写线程调用。全程持有 write.mu，使追加行、构帧、发布和封表
// 落在同一个块边界上，避免封表把尚未发布的一批数据切开。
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
	// 第 1 步：把接入块里的每个完整帧写入内存表未发布区（wrows）并编码到 walBuf。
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

	// 第 2 步：追加共享 WAL 成功后才一次性发布内存行。
	err := tbl.appendWALAndPublish(m)
	if tbl.write.budget != nil {
		// 行和槽位已移交给内存表，接入块只归还尚未转移给内存表的预留额度。
		blk.reserved -= m.Settle()
		tbl.trimWriteWorkspace()
	}
	if profile != nil {
		profile.drainCycles.Add(threadCycles() - cycleStart)
	}
	if err != nil {
		return err
	}
	// 第 3 步：活动内存表达到封表阈值时立即封存，交给后台刷盘线程。
	if m.Bytes >= tbl.opts.MemtableBytes {
		tbl.sealLocked()
	}
	return tbl.err()
}

// appendBatch 将一个帧（可能含多个合并的小批）的定长点写入内存表未发布区并编入 WAL 帧缓冲。
func (tbl *Table) appendBatch(m *tableBuffer, pts []ingestPoint) {
	if tbl.kind != columncodec.Float64 {
		tbl.appendScalarBatch(m, pts)
		return
	}
	mul := tbl.write.precMul
	// 浮点 WAL 子帧的 scale 字段仅能表示 0–7；精度 8–19 时先按表精度舍入，
	// 再强制走 raw 区保存舍入后的 IEEE 754 位，避免重放时精度丢失。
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

// appendWALAndPublish 先把整块帧追加进共享 WAL，成功后再一次性 Publish 本块涉及的所有序列。
// 每个序列只推进一次三下标读前缀，确保读者不会看到“只发布了一半”的批次。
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
