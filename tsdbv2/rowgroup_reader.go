package tsdbv2

import (
	"encoding/binary"
	"math"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

type encodedRun struct {
	sid           uint32
	rows          int
	times, values []byte
}

type rowGroupReader struct {
	base                   int64
	remaining, rowsLeft    uint64
	sid                    uint32
	table, vectors, values []byte
	fields                 int // unsigned fields after each series delta
	valueOffset            uint64
}

func openRowGroup(raw []byte) (rowGroupReader, error) {
	base, n := binary.Varint(raw)
	if n <= 0 {
		return rowGroupReader{}, errCorrupt
	}
	raw = raw[n:]
	fields := 5
	if len(raw) > 0 && raw[0] == 0 {
		fields = 4 // contiguous QVC columns, only their lengths are stored
		raw = raw[1:]
	}
	var header [5]uint64 // rows, runs, table bytes, vector bytes, value bytes
	for i := range header {
		value, n := binary.Uvarint(raw)
		if n <= 0 {
			return rowGroupReader{}, errCorrupt
		}
		header[i], raw = value, raw[n:]
	}
	rows, runs, tableBytes, vectorBytes := header[0], header[1], header[2], header[3]
	if runs == 0 || runs > rows || rows > maxRows || tableBytes > uint64(len(raw)) || runs > tableBytes/uint64(1+fields) {
		return rowGroupReader{}, errCorrupt
	}
	table, rest := raw[:tableBytes], raw[tableBytes:]
	if vectorBytes > uint64(len(rest)) {
		return rowGroupReader{}, errCorrupt
	}
	vectors, values := rest[:vectorBytes], rest[vectorBytes:]
	if header[4] != uint64(len(values)) {
		return rowGroupReader{}, errCorrupt
	}
	return rowGroupReader{base: base, remaining: runs, rowsLeft: rows, table: table, vectors: vectors, values: values, fields: fields}, nil
}

func (g *rowGroupReader) next() (encodedRun, error) {
	delta, n := binary.Varint(g.table)
	if n <= 0 || delta < 0 || delta > math.MaxUint32-int64(g.sid) {
		return encodedRun{}, errCorrupt
	}
	g.table = g.table[n:]
	var fields [5]uint64 // rows, timestamp offset/length, optional value offset, value length
	for i := range g.fields {
		v, n := binary.Uvarint(g.table)
		if n <= 0 {
			return encodedRun{}, errCorrupt
		}
		fields[i], g.table = v, g.table[n:]
	}
	rows, toff, tlen := fields[0], fields[1], fields[2]
	voff, vlen := g.valueOffset, fields[3]
	if g.fields == 5 {
		voff, vlen = fields[3], fields[4]
	}
	// A run is decoded into scratch at once. Bound it before expanding
	// either the timestamp vector or the QVC column.
	if rows == 0 || rows > defaultGroupRows || rows > g.rowsLeft ||
		toff > uint64(len(g.vectors)) || tlen > uint64(len(g.vectors))-toff ||
		voff > uint64(len(g.values)) || vlen > uint64(len(g.values))-voff {
		return encodedRun{}, errCorrupt
	}
	g.sid += uint32(delta)
	g.remaining--
	g.rowsLeft -= rows
	g.valueOffset = voff + vlen
	if g.remaining == 0 && (g.rowsLeft != 0 || len(g.table) != 0 || g.fields == 4 && g.valueOffset != uint64(len(g.values))) {
		return encodedRun{}, errCorrupt
	}
	return encodedRun{sid: g.sid, rows: int(rows), times: g.vectors[toff : toff+tlen], values: g.values[voff : voff+vlen]}, nil
}

// runVisitor receives scratch slices valid until the next decoded run.
type runVisitor func(sid uint32, ts []int64, val []float64)
type wordVisitor func(sid uint32, ts []int64, val []uint64)
type columnVisitor func(sid uint32, ts []int64, column columncodec.Column)

func decodeGroup(raw []byte, filter bool, sid uint32, visit runVisitor, s *scratchRows) error {
	return decodeGroupColumns(raw, filter, sid, columncodec.Float64, func(id uint32, ts []int64, values columncodec.Column) {
		s.val = floatValues(s.val, values.Words)
		visit(id, ts, s.val)
	}, s)
}

func decodeGroupColumns(raw []byte, filter bool, sid uint32, kind columncodec.Kind, visit columnVisitor, s *scratchRows) error {
	g, err := openRowGroup(raw)
	if err != nil {
		return err
	}
	for g.remaining > 0 {
		run, err := g.next()
		if err != nil {
			return err
		}
		if filter && run.sid > sid {
			break
		}
		if filter && run.sid < sid {
			continue
		}
		values, err := s.decodePartColumn(g.base, run, kind)
		if err != nil {
			return err
		}
		visit(run.sid, s.ts, values)
	}
	return nil
}

func (s *scratchRows) decodePartRun(base int64, run encodedRun) error {
	values, err := s.decodePartColumn(base, run, columncodec.Float64)
	if err == nil {
		s.val = floatValues(s.val, values.Words)
	}
	return err
}

func (s *scratchRows) decodePartColumn(base int64, run encodedRun, kind columncodec.Kind) (columncodec.Column, error) {
	var rest []byte
	var err error
	s.ts, rest, err = decodeTimeBlock(run.times, base, run.rows, s.ts[:0])
	if err != nil || len(rest) != 0 {
		return columncodec.Column{}, errCorrupt
	}
	return decodeDenseColumn(run.values, run.rows, kind)
}
