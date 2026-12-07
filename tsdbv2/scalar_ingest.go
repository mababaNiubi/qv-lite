package tsdbv2

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Normalize the complete user batch before reserving a queue slot or
// allocating new tag IDs. Conversion failures leave no partial batch.
func (db *DB) writeValueBatch(pts []ValuePoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := db.err(); err != nil {
		return err
	}
	if err := db.shared.owner.journal.admit(); err != nil {
		return err
	}
	limit := db.snap.Load().expireBefore
	if db.opts.Retention > 0 {
		limit = max(limit, db.now()-int64(db.opts.Retention))
	}
	if db.shared.kind == compoundStructure {
		db.shared.schemaGate.RLock()
		defer db.shared.schemaGate.RUnlock()
	}
	if variablePayload(db.shared.kind) {
		return db.enqueueText(pts, limit)
	}
	words := make([]uint64, len(pts))
	for i, p := range pts {
		if limit > 0 && p.Timestamp < limit {
			return ErrExpired
		}
		if p.Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(p.Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
		v, err := valueWord(db.shared.kind, p.Value)
		if err != nil {
			return fmt.Errorf("point %d: %w", i, err)
		}
		words[i] = v
	}
	b, err := db.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i, p := range pts {
		b.pts = append(b.pts, ingestPoint{s: db.resolveSeries(p.Tag), ts: p.Timestamp, word: words[i]})
	}
	db.acceptBatch(b, len(pts))
	return nil
}

// Integer and boolean tables share the series/time columns of float frames.
// The value section is either signed varints or one bit per value. The
// database WAL checksums the complete block including these frame lengths.
func (db *DB) appendScalarBatch(m *memtable, pts []ingestPoint, touched []*seriesBuf) []*seriesBuf {
	kind := db.shared.kind
	f := &db.frameB
	f.reset(pts[0].ts, len(pts))
	for _, p := range pts {
		touched = m.appendUnpublished(p.s, row{p.ts, p.word}, !db.noBufCache, touched)
		f.addCoordinates(p.s.id, p.ts)
		if kind == columncodec.Int64 {
			f.vals.varint(int64(p.word))
		} else if p.word != 0 {
			f.mask[f.rows>>6] |= 1 << (f.rows & 63)
		}
		f.rows++
	}
	m.rows += len(pts)
	m.bytes += int64(len(pts)) * 16
	db.walBuf = f.finishScalar(db.walBuf, kind)
	return touched
}

func (f *frameBuilder) appendScalarHeader(dst []byte, kind columncodec.Kind) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	flags := byte(0)
	if f.time.n == 0 {
		flags = colTimeSame
	}
	dst = append(dst, byte(kind), flags)
	dst = binary.AppendVarint(dst, f.base)
	dst = binary.AppendUvarint(dst, uint64(f.rows))
	dst = append(dst, f.sid.b[:f.sid.n]...)
	return append(dst, f.time.b[:f.time.n]...)
}

func (f *frameBuilder) finishScalar(dst []byte, kind columncodec.Kind) []byte {
	start := len(dst)
	dst = f.appendScalarHeader(dst, kind)
	if kind == columncodec.Int64 {
		dst = append(dst, f.vals.b[:f.vals.n]...)
	} else {
		valueStart := len(dst)
		for _, w := range f.mask {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
		dst = dst[:valueStart+(f.rows+7)/8]
	}
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start-4))
	return dst
}

func (s *scratchRows) readScalarHeader(b []byte, kind columncodec.Kind) ([]byte, error) {
	if len(b) < 2 || b[0] != byte(kind) || b[1]&^colTimeSame != 0 {
		return nil, errCorrupt
	}
	same := b[1]&colTimeSame != 0
	base, n := binary.Varint(b[2:])
	if n <= 0 || base < 0 {
		return nil, errCorrupt
	}
	b = b[2+n:]
	rows, n := binary.Uvarint(b)
	if n <= 0 || rows == 0 || rows > uint64(len(b)-n) {
		return nil, errCorrupt
	}
	b = b[n:]
	s.sid, s.ts = s.sid[:0], s.ts[:0]
	var prev int64
	for i := uint64(0); i < rows; i++ {
		d, n := binary.Varint(b)
		if n <= 0 || d < -prev || d > math.MaxUint32-prev {
			return nil, errCorrupt
		}
		prev += d
		s.sid = append(s.sid, uint32(prev))
		b = b[n:]
	}
	for i := uint64(0); i < rows; i++ {
		ts := base
		if !same {
			d, n := binary.Varint(b)
			if n <= 0 || d < -base || d > math.MaxInt64-base {
				return nil, errCorrupt
			}
			ts += d
			b = b[n:]
		}
		s.ts = append(s.ts, ts)
	}
	return b, nil
}

func decodeScalarFrame(b []byte, kind columncodec.Kind, restore func(uint32, int64, uint64), s *scratchRows) error {
	b, err := s.readScalarHeader(b, kind)
	if err != nil {
		return err
	}
	rows := uint64(len(s.sid))
	if kind == columncodec.Bool {
		if uint64(len(b)) != (rows+7)/8 || (rows%8 != 0 && b[len(b)-1]>>(rows%8) != 0) {
			return errCorrupt
		}
		for i, id := range s.sid {
			restore(id, s.ts[i], uint64(b[i/8]>>(i%8)&1))
		}
		return nil
	}
	for i, id := range s.sid {
		word, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		restore(id, s.ts[i], uint64(word))
		b = b[n:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	return nil
}
