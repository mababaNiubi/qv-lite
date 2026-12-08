package tsdbv2

import (
	"math"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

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

// WriteBatch validates and enqueues the whole batch. A successful return
// acknowledges admission. The worker publishes the batch after writing its
// block's WAL frames. Queries wait for previously admitted batches. Flush and Sync
// also wait for the worker and report any write failure.
func (db *DB) WriteBatch(pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	if err := db.err(); err != nil {
		return err
	}
	if db.shared != nil {
		if err := db.shared.owner.journal.admit(); err != nil {
			return err
		}
	}
	limit := db.snap.Load().expireBefore
	if db.opts.Retention > 0 {
		limit = max(limit, db.now()-int64(db.opts.Retention))
	}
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

// ingestBlock appends the batches of one block to the active memtable,
// hands their frames to the WAL in one write and publishes their rows. It
// runs on the worker under sealMu, so that a seal never splits a block.
func (db *DB) ingestBlock(blk *ingestBlock) error {
	if err := db.err(); err != nil {
		return err
	}
	db.sealMu.Lock()
	defer db.sealMu.Unlock()
	m := db.active
	beforeRows, beforeSeries := m.rows, len(m.bufs.dense)+len(m.bufs.sparse)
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
	// Every series the block touched is published once, with all of its
	// rows: a block becomes visible as a whole once its frames are in the
	// WAL, which keeps each batch atomic and needs a fraction of the
	// entries of a publish per batch.
	err := db.drain(blockTouched)
	if db.writeBudget != nil {
		mem := m.writeBufferCharge(beforeRows, beforeSeries)
		m.writeBytes += mem
		blk.reserved -= mem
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
	mul := db.precMul
	// The existing float WAL has scale codes 0–7. Higher precision uses
	// the normalized float bits in its raw section, including on replay.
	walScaleFits := db.opts.FloatPrecision <= maxScale
	f := &db.frameB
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
		db.walBuf = f.finishShared(db.walBuf, db.opts.FloatPrecision)
	} else {
		db.frameSeq++
		if encode {
			db.walBuf = f.finish(db.walBuf, db.frameSeq, db.opts.FloatPrecision)
		} else {
			// Benchmark only: keep the size while omitting the encoding.
			db.walBuf = append(db.walBuf, make([]byte, walFrameHeader+len(pts)*10)...)
		}
		m.maxSeq = db.frameSeq
	}
	m.rows += len(pts)
	m.bytes += int64(len(pts)) * 16
	return blockTouched
}

func (m *memtable) appendUnpublished(s *series, r row, cache bool, touched []*seriesBuf) []*seriesBuf {
	b := m.buffer(s, cache)
	if n := len(b.wrows); n > 0 {
		switch {
		case r.ts < b.wrows[n-1].ts:
			b.noteBreak(n)
		case r.ts == b.wrows[n-1].ts:
			b.wDup = true
		}
	}
	b.appendRow(r)
	if b.block != m.block {
		b.block = m.block
		touched = append(touched, b)
	}
	return touched
}

// drain hands the block's frames to the WAL in one write and then publishes
// the rows of the series the block touched. Readers see exactly the rows
// whose frames reached the OS, so it is the visibility barrier. Only the
// worker calls it, once per block, and nothing appends between the write
// and the publish, so the publish takes the worker's rows as they are.
func (db *DB) drain(touched []*seriesBuf) error {
	if len(db.walBuf) == 0 {
		return nil
	}
	if db.shared != nil {
		return db.appendShared(touched)
	}
	// Series records reach the OS before the frames that reference them.
	if err := db.cat.flushPending(); err != nil {
		db.fail(err)
		return err
	}
	if db.ablate&ablateWrite == 0 {
		t0 := int64(0)
		if db.ingest.timing {
			t0 = monotonicNanos()
		}
		err := db.wal.append(db.walBuf, db.frameSeq)
		if t0 != 0 {
			db.ingest.mu.Lock()
			db.ingest.writeNs = append(db.ingest.writeNs, monotonicNanos()-t0)
			db.ingest.writeBytes += int64(len(db.walBuf))
			db.ingest.writeN++
			db.ingest.mu.Unlock()
		}
		if err != nil {
			db.fail(err)
			return err
		}
	}
	if db.ablate&ablatePublish == 0 && len(touched) > 0 {
		touched[0].m.publishAll(touched)
	}
	db.walBuf = db.walBuf[:0]
	return nil
}
