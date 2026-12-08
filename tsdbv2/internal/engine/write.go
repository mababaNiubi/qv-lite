package engine

import (
	"math"
	"sync"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// tableWrite 持有活动内存表及其 WAL 编码工作区。
// 打开时由恢复流程独占。启动后，写线程持有 mu 追加及发布，封表也使用同一把锁。
type tableWrite struct {
	mu     sync.Mutex
	active *memtable

	walBuf  []byte
	frame   frameBuilder
	seq     uint64  // 独立 WAL 最后一帧的序号
	precMul float64 // 10 的精度次幂，0 表示保持原值

	budget     *writeBufferBudget // 额度在接入队列的锁下结算
	recovering bool               // 仅打开阶段的有界回放可以设置
}

// Stages a benchmark may leave out of the write path, to price one stage
// as the difference between two runs. Not for anything else.
const (
	ablateFrame   = 1 // frame encoding (the padding keeps the write volume)
	ablateWrite   = 2 // the WAL write
	ablatePublish = 4 // publishing rows to readers
)

func (db *DB) Write(tag string, ts int64, val float64) error {
	return db.WriteBatch([]Point{{Tag: tag, Timestamp: ts, Value: val}})
}

// WriteBatch 校验并接收整批。成功返回时数据已经进入队列。
// 写线程追加这批所属的 WAL 帧后才发布内存行。查询、Flush 和 Sync
// 会等待此前接收的批次完成发布，并报告写线程的错误。
func (db *DB) WriteBatch(pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	if err := db.err(); err != nil {
		return err
	}
	if err := db.waitWALBudget(); err != nil {
		return err
	}
	limit := db.writeCutoff()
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
	return db.enqueue(pts)
}

// waitWALBudget 在接收前等库级 WAL 回到可写水位。等待方尚未占用表锁，
// 既有批次和触发回收的刷出仍能继续。
func (db *DB) waitWALBudget() error {
	if db.shared != nil {
		return db.shared.owner.journal.admit()
	}
	return nil
}

// writeCutoff 固定本次校验使用的时间下界，整批使用同一个值。
func (db *DB) writeCutoff() int64 {
	limit := db.view.current.Load().expireBefore
	if db.opts.Retention > 0 {
		limit = max(limit, db.now()-int64(db.opts.Retention))
	}
	return limit
}

// ingestBlock 由写线程执行。持有 write.mu，把追加行、构帧、发布和封表
// 放在同一个写入块的边界上，避免封表切开一个待发布的批次。
func (db *DB) ingestBlock(blk *ingestBlock) error {
	if err := db.err(); err != nil {
		return err
	}
	db.write.mu.Lock()
	defer db.write.mu.Unlock()
	m := db.write.active
	m.block++
	blockTouched := m.pubTouched[:0]
	profile := db.ingest.profile
	var cycleStart uint64
	if profile != nil {
		cycleStart = threadCycles()
	}
	start := 0
	for _, end := range blk.frameEnds {
		if len(blk.texts) > 0 {
			blockTouched = db.appendTextBatch(m, blk.pts[start:end], blk.texts[start:end], blockTouched)
		} else {
			blockTouched = db.appendBatch(m, blk.pts[start:end], blockTouched)
		}
		start = end
	}
	if profile != nil {
		now := threadCycles()
		profile.loopCycles.Add(now - cycleStart)
		cycleStart = now
	}
	m.pubTouched = blockTouched
	err := db.appendWALAndPublish(blockTouched)
	if db.write.budget != nil {
		// 行和槽位由内存表接管。块只归还尚未移交的预留。
		blk.reserved -= m.settleWriteBuffer()
		db.trimWriteWorkspace()
	}
	if profile != nil {
		profile.drainCycles.Add(threadCycles() - cycleStart)
	}
	if err != nil {
		return err
	}
	if m.bytes >= db.opts.MemtableBytes {
		db.sealLocked()
	}
	return db.err()
}

// appendBatch appends one frame of complete client batches to m:
// one pass over the points, each adding a row to the memtable and its
// series delta, time and value to the frame. It returns the block's list
// of touched series, grown by the series of this batch.
func (db *DB) appendBatch(m *memtable, pts []ingestPoint, blockTouched []*seriesBuf) []*seriesBuf {
	if db.shared != nil && db.shared.kind != columncodec.Float64 {
		return db.appendScalarBatch(m, pts, blockTouched)
	}
	mul := db.write.precMul
	// The existing float WAL has scale codes 0–7. Higher precision uses
	// the normalized float bits in its raw section, including on replay.
	walScaleFits := db.opts.FloatPrecision <= maxScale
	f := &db.write.frame
	f.reset(pts[0].ts, len(pts))
	encode := db.ablate&ablateFrame == 0
	for i := range pts {
		p := &pts[i]
		v, n, scaled := roundValue(math.Float64frombits(p.word), mul)
		blockTouched = m.appendUnpublished(p.s, floatRow(p.ts, v), !db.noBufCache, blockTouched)
		if encode {
			f.add(p.s.id, p.ts, scaled && walScaleFits, n, v)
		}
	}
	if db.shared != nil {
		db.write.walBuf = f.finishShared(db.write.walBuf, db.opts.FloatPrecision)
	} else {
		db.write.seq++
		if encode {
			db.write.walBuf = f.finish(db.write.walBuf, db.write.seq, db.opts.FloatPrecision)
		} else {
			// Benchmark only: keep the size while omitting the encoding.
			db.write.walBuf = append(db.write.walBuf, make([]byte, walFrameHeader+len(pts)*10)...)
		}
		m.maxSeq = db.write.seq
	}
	m.rows += len(pts)
	m.bytes += int64(len(pts)) * 16
	return blockTouched
}

// appendWALAndPublish 将一个块的帧一起追加到 WAL，成功后发布这个块修改的序列。
// 写线程在追加与发布之间独占工作区。每个序列只发布一次前缀，保留批次原子性。
func (db *DB) appendWALAndPublish(touched []*seriesBuf) error {
	if len(db.write.walBuf) == 0 {
		return nil
	}
	if db.shared != nil {
		if err := db.appendSharedWAL(touched); err != nil {
			return err
		}
	} else if err := db.appendStandaloneWAL(); err != nil {
		return err
	}
	if len(touched) > 0 && (db.shared != nil || db.ablate&ablatePublish == 0) {
		db.write.active.publishAll(touched)
	}
	db.write.walBuf = db.write.walBuf[:0]
	return nil
}

func (db *DB) appendStandaloneWAL() error {
	// 独立 WAL 帧只记录序列 ID，SERIES 必须先写出它引用的名称。
	if err := db.cat.flushPending(); err != nil {
		db.fail(err)
		return err
	}
	if db.ablate&ablateWrite == 0 {
		t0 := int64(0)
		if db.ingest.timing {
			t0 = monotonicNanos()
		}
		err := db.wal.append(db.write.walBuf, db.write.seq)
		if t0 != 0 {
			db.ingest.mu.Lock()
			db.ingest.writeNs = append(db.ingest.writeNs, monotonicNanos()-t0)
			db.ingest.writeBytes += int64(len(db.write.walBuf))
			db.ingest.writeN++
			db.ingest.mu.Unlock()
		}
		if err != nil {
			db.fail(err)
			return err
		}
	}
	return nil
}
