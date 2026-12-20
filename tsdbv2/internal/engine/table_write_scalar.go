package engine

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// 本文件是 ValueTable 的写入分发入口（writeValueBatch），并负责定长标量表（Int64 / Bool）的
// WAL 子帧编解码；变长表（String / Unknown / Structure）会在校验后转交 table_write_payload.go。
//
// writeValueBatch 在分配队列空间和序列 ID 前完成整批转换。
// 任一值不符合表定义就返回错误，调用方可以修正后重交整批。
func (tbl *Table) writeValueBatch(pts []ValuePoint) error {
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
	if tbl.kind == qvp.Structure {
		tbl.schemaGate.RLock()
		defer tbl.schemaGate.RUnlock()
	}
	if qvp.VariablePayload(tbl.kind) {
		return tbl.enqueuePayload(pts, limit)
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
		v, err := valueWord(tbl.kind, p.Value)
		if err != nil {
			return fmt.Errorf("point %d: %w", i, err)
		}
		words[i] = v
	}
	b, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i, p := range pts {
		b.pts = append(b.pts, ingestPoint{s: tbl.resolveSeries(p.Tag), TS: p.Timestamp, Word: words[i]})
	}
	tbl.acceptBatch(b, len(pts))
	return nil
}

// Integer and boolean tables share the series/time columns of float frames.
// The value section is either signed varints or one bit per value. The
// database WAL checksums the complete block including these frame lengths.
func (tbl *Table) appendScalarBatch(m *tableBuffer, pts []ingestPoint) {
	kind := tbl.kind
	f := &tbl.write.frame
	f.reset(pts[0].TS, len(pts))
	for _, p := range pts {
		m.Append(&p.s.Series, row{TS: p.TS, Word: p.Word}, !tbl.noBufCache)
		f.addCoordinates(p.s.ID, p.TS)
		if kind == columncodec.Int64 {
			f.vals.varint(int64(p.Word))
		} else if p.Word != 0 {
			f.mask[f.rows>>6] |= 1 << (f.rows & 63)
		}
		f.rows++
	}
	m.Rows += len(pts)
	m.Bytes += int64(len(pts)) * 16
	tbl.write.walBuf = f.finishScalar(tbl.write.walBuf, kind)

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
	s.sid, s.TS = s.sid[:0], s.TS[:0]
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
		s.TS = append(s.TS, ts)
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
			restore(id, s.TS[i], uint64(b[i/8]>>(i%8)&1))
		}
		return nil
	}
	for i, id := range s.sid {
		word, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		restore(id, s.TS[i], uint64(word))
		b = b[n:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	return nil
}
