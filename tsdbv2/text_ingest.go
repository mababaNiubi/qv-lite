package tsdbv2

import (
	"encoding/binary"
	"fmt"
	"strings"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

const stringHeaderBytes = int64(unsafe.Sizeof(""))

func (db *DB) enqueueText(pts []ValuePoint, cutoff int64) error {
	values := make([]string, len(pts))
	// Account for the resolved queue rows, parallel string headers and their
	// owned bytes when deciding whether unrelated batches may share a block.
	size := int64(len(pts)) * (int64(unsafe.Sizeof(ingestPoint{})) + stringHeaderBytes)
	for i, p := range pts {
		if cutoff > 0 && p.Timestamp < cutoff {
			return ErrExpired
		}
		if p.Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(p.Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
		v, err := valueText(p.Value)
		if err != nil {
			return fmt.Errorf("point %d: %w", i, err)
		}
		values[i] = v
		size += int64(len(v))
	}
	blk, err := db.reserveBatch(len(pts), size)
	if err != nil {
		return err
	}
	for i, p := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: db.resolveSeries(p.Tag), ts: p.Timestamp})
		// A substring of a caller's large input should retain only its value
		// bytes while queued, in the memtable or kept by an old query.
		blk.texts = append(blk.texts, strings.Clone(values[i]))
	}
	blk.textBytes += size
	db.acceptBatch(blk, len(pts))
	return nil
}

func (db *DB) appendTextBatch(m *memtable, pts []ingestPoint, values []string, touched []*seriesBuf) []*seriesBuf {
	base := len(m.wtexts)
	previousCap := cap(m.wtexts)
	m.wtexts = append(m.wtexts, values...)
	m.bytes += int64(cap(m.wtexts)-previousCap) * stringHeaderBytes
	f := &db.frameB
	f.reset(pts[0].ts, len(pts))
	for i, p := range pts {
		touched = m.appendUnpublished(p.s, row{p.ts, uint64(base + i)}, !db.noBufCache, touched)
		f.addCoordinates(p.s.id, p.ts)
		f.rows++
	}
	start := len(db.walBuf)
	buf := f.appendScalarHeader(db.walBuf, columncodec.String)
	for _, v := range values {
		buf = binary.AppendUvarint(buf, uint64(len(v)))
		buf = append(buf, v...)
		m.bytes += int64(len(v))
	}
	binary.LittleEndian.PutUint32(buf[start:], uint32(len(buf)-start-4))
	db.walBuf = buf
	m.rows += len(pts)
	m.bytes += 16 * int64(len(pts))
	return touched
}

func (db *DB) replayTextFrame(frame []byte) error {
	state, m := db.shared, db.active
	b, err := state.scratch.readScalarHeader(frame, columncodec.String)
	if err != nil {
		return err
	}
	before := cap(m.wtexts)
	for i, id := range state.scratch.sid {
		size, n := binary.Uvarint(b)
		if n <= 0 || size > MaxTextBytes || size > uint64(len(b)-n) {
			return errCorrupt
		}
		b = b[n:]
		s := state.byID[id]
		if s == nil {
			return errCorrupt
		}
		if ts := state.scratch.ts[i]; ts >= state.cutoff {
			// The journal owns b only during replay. Retain exactly this
			// string, including an empty string, in the recovered memtable.
			idx := len(m.wtexts)
			m.wtexts = append(m.wtexts, string(b[:size]))
			m.bytes += int64(size)
			m.appendWord(s, ts, uint64(idx))
		}
		b = b[size:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	m.bytes += int64(cap(m.wtexts)-before) * stringHeaderBytes
	// Recovery is single threaded, before any snapshots escape.
	m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)]
	return nil
}
