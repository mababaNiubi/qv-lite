package tsdbv2

import (
	"fmt"
	"math"
	"path/filepath"
)

func (db *DB) replayBudgetedWAL(dir string, cutoff int64) error {
	b := db.writeBudget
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
	db.wal, db.frameSeq = w, w.nextSeq-1
	if db.frameSeq == watermark {
		return nil
	}

	// Opening with a smaller budget can create checkpoints. These must be
	// durable before we retire the preexisting recovery log even in SyncOff.
	if err := db.cat.f.Sync(); err != nil {
		return err
	}
	durable := db.parts.durable
	db.budgetRecovery, db.parts.durable = true, true
	defer func() { db.budgetRecovery, db.parts.durable = false, durable }()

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
	db, b := r.db, r.db.writeBudget
	r.points = r.points[:0]
	err := decodeWALFrame(kind, data, r.collect, &r.scratch, r.limit)
	if err != nil {
		return err
	}
	// Charge for the worst case before touching the active table. A frame
	// is indivisible at the checkpoint. The previous frame is complete.
	need := int64(len(r.points)) * (bufferRowBytes + bufferSeriesBytes)
	if need > b.stats.Limit-b.stats.Used {
		if err := db.flushReplayMemtable(); err != nil {
			return err
		}
	}
	if need > b.stats.Limit-b.stats.Used {
		return ErrWALFrameTooLarge
	}
	b.add(need)
	m := db.active
	rows, series := m.rows, len(m.bufs.dense)+len(m.bufs.sparse)
	for _, p := range r.points {
		m.appendWord(p.s, p.ts, p.word)
	}
	retained := m.writeBufferCharge(rows, series)
	m.writeBytes += retained
	b.stats.Used -= need - retained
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
	m := db.active
	m.writeRefs.Add(1)
	defer db.releaseWriteMemtable(m)
	db.active = newMemtable()
	db.swap(func(s *snapshot) { s.active = db.active })
	return db.commitMemtable(m, false)
}
