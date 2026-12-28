package engine

import (
	"math"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// 本文件串联浮点表写入主流程（队列交接见 table_ingest.go，WAL 块封装见 table_wal.go）：
//
//	调用方线程：Write / WriteBatch → waitWALBudget（库级盘预算）→ 校验过期/负时间/tag 长度 → enqueue
//	表写线程：  ingestBlock → BeginBlock → 逐帧 appendBatch（写未发布区 + 编 WAL 帧）
//	                        → appendWALAndPublish（先写 WAL 成功再 Publish）→ 按需 sealLocked
//
// 核心对象与不变量：
//   - tableWrite 持有活动内存表及单表唯一复用的 WAL 构帧工作区（启动恢复阶段独占；运行期由 write.mu 串行化）。
//   - 返回 nil 只表示已进入接入队列，不表示已写 WAL 或对查询可见；查询等待发布，Flush/Sync 会先 waitIngest()。
//   - 必须先写共享 WAL 成功再调 Publish()，确保 WAL 追加失败的批次永远不会对读者可见。
//   - 浮点精度舍入放在写线程而不是调用线程，避免调用方额外分配切片；WAL 浮点子帧的 scale 字段上限为 7，
//     精度 8–19 会先按表精度舍入，再强制落 raw 区原样保存 IEEE 754 位，保证重放逐位一致。

// tableWrite 持有活动内存表及其 WAL 构帧工作区。
type tableWrite struct {
	mu     sync.Mutex
	active *tableBuffer

	walBuf  []byte
	frame   frameBuilder
	precMul float64 // 10^FloatPrecision，0 表示保持原始 float64 位

	budget *writeBufferBudget // 表级内存预算（仅定长表启用；额度变更在 ingest.mu 下完成）
}

// -----------------------------------------------------------------------------
// 调用方线程入口：准入与整批校验
// -----------------------------------------------------------------------------

// Write 是 WriteBatch 的单点便利入口。
func (tbl *Table) Write(tag string, ts int64, val float64) error {
	return tbl.WriteBatch([]Point{{Tag: tag, Timestamp: ts, Value: val}})
}

// WriteBatch 整批校验并接收数据。成功返回表示已交接给接入队列，
// 需等表写线程追加所属共享 WAL 块并调用 Publish 后才对查询可见。
func (tbl *Table) WriteBatch(pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	// 先过库级 WAL 盘预算准入：此时未持有任何表锁，阻塞等待时不会卡住负责释放日志段的刷盘任务。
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

// waitWALBudget 在入队前等待库级共享 WAL 回到可写水位（见 database_journal.go）。
func (tbl *Table) waitWALBudget() error {
	return tbl.owner.journal.admit()
}

// writeCutoff 计算本批校验的时间下界（取 MANIFEST 过期线与当前 Retention 的较大值）。
// 注意：此处不持有 filesMu 而直接读 view.current，因此 closeFiles 必须保留空快照而不是置 nil。
func (tbl *Table) writeCutoff() int64 {
	limit := tbl.view.current.Load().expireBefore
	if tbl.opts.Retention > 0 {
		limit = max(limit, tbl.now()-int64(tbl.opts.Retention))
	}
	return limit
}

// -----------------------------------------------------------------------------
// 表写线程主流程：写未发布区 → 追加 WAL → Publish → 结算预算 → 按需封表
// -----------------------------------------------------------------------------

// ingestBlock 由表写线程调用。全程持有 write.mu，使追加行、构帧、发布与封表落在同一个块边界上，
// 防止并发封表把尚未发布的批次切到两张内存表里。
func (tbl *Table) ingestBlock(blk *ingestBlock) error {
	if err := tbl.err(); err != nil {
		return err
	}
	tbl.write.mu.Lock()
	defer tbl.write.mu.Unlock()
	m := tbl.write.active
	// 只在临近扩容的数组集中翻倍可能跨过软目标时检查本块。新槽、
	// 突发增长和块内再次扩容仍走发布后检查，绝不拆分接入块。
	if hint := m.GrowthHint(); hint > 0 {
		gap := tbl.opts.MemtableBytes - tbl.activeCapacity.Load()
		if hint >= gap {
			for i := range blk.pts {
				gap -= m.CountGrowth(&blk.pts[i].s.Series)
				if gap <= 0 {
					tbl.sealLocked(sealSize)
					if err := tbl.err(); err != nil {
						return err
					}
					m = tbl.write.active
					break
				}
			}
		}
	}
	m.BeginBlock()
	profile := tbl.ingest.profile
	var cycleStart uint64
	if profile != nil {
		cycleStart = threadCycles()
	}
	// 第 1 步：先在 walBuf 开头预留 29B 共享 WAL 帧头，随后把各子帧写入内存表未发布区并紧跟在帧头后编码。
	if len(blk.frameEnds) > 0 {
		var hdr [wal.SharedFrameHeaderSize]byte
		tbl.write.walBuf = append(tbl.write.walBuf[:0], hdr[:]...)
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

	// 第 2 步：追加共享 WAL 成功后才一次性发布本块涉及的所有序列。
	err := tbl.appendWALAndPublish(m)
	if tbl.write.budget != nil {
		// 行与槽位的内存额度已由内存表接管，从接入块账上扣除，避免重复计费；
		// 若本块使 WAL 工作区临时膨胀，立刻裁回固定 workspace。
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
	// 复用本块发布时计算的结构容量。write.mu 保证活动代未发生切换。
	if m.sealCharge(tbl.activeCapacity.Load()) >= tbl.opts.MemtableBytes {
		tbl.sealLocked(sealSize)
	}
	return tbl.err()
}

// appendBatch 将一个子帧（可能由多个 <=256 行的小批合并而成）的定长点写入内存表未发布区并编入 walBuf。
func (tbl *Table) appendBatch(m *tableBuffer, pts []ingestPoint) {
	if tbl.kind != columncodec.Float64 {
		tbl.appendScalarBatch(m, pts)
		return
	}
	mul := tbl.write.precMul
	// WAL 浮点子帧的 scale 字段只占 0–7；精度 8–19 先按表精度舍入，再强制走 raw 区原样保存 8B 浮点位。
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

// appendWALAndPublish 先把整块子帧追加进共享 WAL，成功后才一次性 Publish 本块触及的序列。
// 每个序列只推进一次读前缀，确保读者不会看到“只发布了一半”的块。
func (tbl *Table) appendWALAndPublish(m *tableBuffer) error {
	if len(tbl.write.walBuf) <= wal.SharedFrameHeaderSize {
		tbl.write.walBuf = tbl.write.walBuf[:0]
		return nil
	}
	if err := tbl.appendWALBlock(m.Touched()); err != nil {
		return err
	}
	if len(m.Touched()) > 0 {
		m.Publish()
		tbl.activeCapacity.Store(m.CapacityBytes())
	}
	tbl.write.walBuf = tbl.write.walBuf[:0]
	return nil
}
