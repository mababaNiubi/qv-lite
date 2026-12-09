package qvp

import (
	"encoding/binary"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// Scratch 由一次范围查询或合并游标独占，解码切片可在下一次读取时复用。
type Scratch struct {
	TS  []int64
	val []float64
}

// Floats interprets word lanes as exact float bits using the query's scratch.
func (s *Scratch) Floats(words []uint64) []float64 {
	s.val = FloatValues(s.val, words)
	return s.val
}

type Run struct {
	SID           uint32
	Rows          int
	Times, Values []byte
}

type GroupReader struct {
	base                   int64
	remaining, rowsLeft    uint64
	sid                    uint32
	table, vectors, values []byte
	fields                 int // unsigned fields after each series delta
	valueOffset            uint64
}

func OpenGroup(raw []byte) (GroupReader, error) {
	base, n := binary.Varint(raw)
	if n <= 0 {
		return GroupReader{}, disk.ErrCorrupt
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
			return GroupReader{}, disk.ErrCorrupt
		}
		header[i], raw = value, raw[n:]
	}
	rows, runs, tableBytes, vectorBytes := header[0], header[1], header[2], header[3]
	if runs == 0 || runs > rows || rows > disk.MaxBlockRows || tableBytes > uint64(len(raw)) || runs > tableBytes/uint64(1+fields) {
		return GroupReader{}, disk.ErrCorrupt
	}
	table, rest := raw[:tableBytes], raw[tableBytes:]
	if vectorBytes > uint64(len(rest)) {
		return GroupReader{}, disk.ErrCorrupt
	}
	vectors, values := rest[:vectorBytes], rest[vectorBytes:]
	if header[4] != uint64(len(values)) {
		return GroupReader{}, disk.ErrCorrupt
	}
	return GroupReader{base: base, remaining: runs, rowsLeft: rows, table: table, vectors: vectors, values: values, fields: fields}, nil
}

func (g *GroupReader) Next() (Run, error) {
	delta, n := binary.Varint(g.table)
	if n <= 0 || delta < 0 || delta > math.MaxUint32-int64(g.sid) {
		return Run{}, disk.ErrCorrupt
	}
	g.table = g.table[n:]
	var fields [5]uint64 // rows, timestamp offset/length, optional value offset, value length
	for i := range g.fields {
		v, n := binary.Uvarint(g.table)
		if n <= 0 {
			return Run{}, disk.ErrCorrupt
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
	if rows == 0 || rows > MergeGroupRows || rows > g.rowsLeft ||
		toff > uint64(len(g.vectors)) || tlen > uint64(len(g.vectors))-toff ||
		voff > uint64(len(g.values)) || vlen > uint64(len(g.values))-voff {
		return Run{}, disk.ErrCorrupt
	}
	g.sid += uint32(delta)
	g.remaining--
	g.rowsLeft -= rows
	g.valueOffset = voff + vlen
	if g.remaining == 0 && (g.rowsLeft != 0 || len(g.table) != 0 || g.fields == 4 && g.valueOffset != uint64(len(g.values))) {
		return Run{}, disk.ErrCorrupt
	}
	return Run{SID: g.sid, Rows: int(rows), Times: g.vectors[toff : toff+tlen], Values: g.values[voff : voff+vlen]}, nil
}

// FloatVisitor receives scratch slices valid until the next decoded run.
type FloatVisitor func(sid uint32, ts []int64, val []float64)
type WordVisitor func(sid uint32, ts []int64, val []uint64)

// ColumnVisitor 要保留时间戳或借用的数值时，须在回调内复制。
type ColumnVisitor func(sid uint32, ts []int64, column columncodec.Column)

func DecodeFloats(raw []byte, filter bool, sid uint32, visit FloatVisitor, s *Scratch) error {
	return DecodeColumns(raw, filter, sid, columncodec.Float64, func(id uint32, ts []int64, values columncodec.Column) {
		s.val = FloatValues(s.val, values.Words)
		visit(id, ts, s.val)
	}, s)
}

func DecodeColumns(raw []byte, filter bool, sid uint32, kind columncodec.Kind, visit ColumnVisitor, s *Scratch) error {
	g, err := OpenGroup(raw)
	if err != nil {
		return err
	}
	for g.remaining > 0 {
		run, err := g.Next()
		if err != nil {
			return err
		}
		if filter && run.SID > sid {
			break
		}
		if filter && run.SID < sid {
			continue
		}
		values, err := s.decodePartColumn(g.base, run, kind)
		if err != nil {
			return err
		}
		visit(run.SID, s.TS, values)
	}
	return nil
}

func (s *Scratch) decodePartRun(base int64, run Run) error {
	values, err := s.decodePartColumn(base, run, columncodec.Float64)
	if err == nil {
		s.val = FloatValues(s.val, values.Words)
	}
	return err
}

func (s *Scratch) decodePartColumn(base int64, run Run, kind columncodec.Kind) (columncodec.Column, error) {
	var rest []byte
	var err error
	s.TS, rest, err = disk.DecodeTimeBlock(run.Times, base, run.Rows, s.TS[:0])
	if err != nil || len(rest) != 0 {
		return columncodec.Column{}, disk.ErrCorrupt
	}
	return DecodeDenseColumn(run.Values, run.Rows, kind)
}

func (g *GroupReader) More() bool  { return g.remaining > 0 }
func (g *GroupReader) Base() int64 { return g.base }
