package engine

import (
	"fmt"
	"math"
	"path/filepath"
)

// replayBudgetedWAL 先验证完整待回放历史，再逐帧恢复。
// 预算不足时先同步提交已回放的完整前缀，腾出空间后继续读下一帧。
func (db *DB) replayBudgetedWAL(dir string, cutoff int64) error {
	b := db.write.budget
	watermark := db.man.watermark
	limit := b.maxBatchRows
	// Preserve room for a complete incoming frame while the latest decoded
	// rows are still needed by a synchronous flush. The body, decode arrays
	// and staged row pointers all fit in this workspace.
	replayBytes := int64(limit)*bufferTransientBytes + walReaderWorkspace
	b.add(replayBytes)
	defer db.returnWriteBuffer(replayBytes)
	frameLimit := int64(limit)*64 + 64
	w, err := openWALFrames(dir, defaultWALSize, watermark, frameLimit, budgetWALValidator(limit))
	if err != nil {
		return err
	}
	db.wal, db.write.seq = w, w.nextSeq-1
	if db.write.seq == watermark {
		return nil
	}

	// 缩小预算可能使回放中途生成检查点。即使是 SyncOff，
	// 也要先让这些检查点可恢复，再回收旧日志。
	if err := db.cat.f.Sync(); err != nil {
		return err
	}
	durable := db.parts.durable
	db.write.recovering, db.parts.durable = true, true
	defer func() { db.write.recovering, db.parts.durable = false, durable }()

	replay := budgetWALReplay{db: db, cutoff: cutoff, byID: db.cat.byID(), limit: limit}
	scanner := wal{nextSeq: watermark + 1}
	var body []byte
	for _, segment := range w.segments {
		if segment.maxSeq <= watermark {
			continue
		}
		path := filepath.Join(dir, segment.name)
		info, err := scanner.scanSegment(path, watermark, frameLimit, &body, replay.frame)
		if err != nil {
			return fmt.Errorf("%s: %w", segment.name, err)
		}
		if info.good != info.size || info.last != segment.maxSeq {
			return fmt.Errorf("%s changed while replaying: %w", segment.name, errCorrupt)
		}
	}
	if scanner.nextSeq != w.nextSeq {
		return ErrWALSequence
	}
	if through := db.man.currentWatermark(); through > watermark {
		return w.truncateBefore(through)
	}
	return nil
}

func budgetWALValidator(limit int) walFrameVisitor {
	var scratch scratchRows
	return func(_ uint64, kind byte, data []byte) error {
		return decodeWALFrame(kind, data, ignoreWALRow, &scratch, limit)
	}
}

type budgetWALReplay struct {
	db      *DB
	cutoff  int64
	limit   int
	byID    map[uint32]*series
	scratch scratchRows
	points  []ingestPoint
}

func (r *budgetWALReplay) frame(seq uint64, kind byte, data []byte) error {
	db, b := r.db, r.db.write.budget
	r.points = r.points[:0]
	err := decodeWALFrame(kind, data, r.collect, &r.scratch, r.limit)
	if err != nil {
		return err
	}
	// Charge for the worst case before touching the active table. A frame
	// is indivisible at the checkpoint. The previous frame is complete.
	var need int64
	if len(r.points) > 0 {
		need = int64(len(r.points))*bufferMemReservation + b.slotSlack
	}
	if need > b.stats.Limit-b.stats.Used {
		if err := db.flushReplayMemtable(); err != nil {
			return err
		}
	}
	if need > b.stats.Limit-b.stats.Used {
		return ErrWALFrameTooLarge
	}
	b.add(need)
	m := db.write.active
	for _, p := range r.points {
		m.appendWord(p.s, p.ts, p.word)
	}
	b.stats.Used -= need - m.settleWriteBuffer()
	m.maxSeq = seq // fully expired frames still advance the checkpoint
	return nil
}

func (r *budgetWALReplay) collect(sid uint32, ts int64, val float64) {
	if ts < r.cutoff {
		return
	}
	if s := r.byID[sid]; s != nil {
		r.points = append(r.points, ingestPoint{s: s, ts: ts, word: math.Float64bits(val)})
	} else {
		r.db.droppedRows++
	}
}

func (db *DB) flushReplayMemtable() error {
	m := db.write.active
	m.writeRefs.Add(1)
	defer db.releaseWriteMemtable(m)
	db.write.active = db.newActiveMemtable()
	db.swap(func(s *snapshot) { s.active = db.write.active })
	return db.commitMemtable(m, false)
}
