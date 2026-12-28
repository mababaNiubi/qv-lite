package qvp

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// Scratch 由一次范围查询或合并游标独占，解码切片可在下一次读取时复用。
type Scratch struct {
	TS    []int64
	val   []float64
	words []uint64
}

// Floats 将 64 位字切片按 IEEE 754 位模式解释为 float64（复用查询 scratch）。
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
	order                  disk.RunOrder
	base                   int64
	remaining, rowsLeft    uint64
	sid                    uint32
	table, vectors, values []byte
	valueOffset            uint64
}

// OpenGroup 读取普通 Run 目录。包括短行组的通用入口是 DecodeColumns 和 DecodeRange。
func OpenGroup(raw []byte) (GroupReader, error) {
	base, n := binary.Varint(raw)
	if n <= 0 {
		return GroupReader{}, disk.ErrCorrupt
	}
	raw = raw[n:]
	var header [5]uint64 // rows, runs, table bytes, vector bytes, value bytes
	for i := range header {
		value, n := binary.Uvarint(raw)
		if n <= 0 {
			return GroupReader{}, disk.ErrCorrupt
		}
		header[i], raw = value, raw[n:]
	}
	rows, runs, tableBytes, vectorBytes := header[0], header[1], header[2], header[3]
	if runs == 0 || runs > rows || rows > disk.MaxBlockRows || tableBytes > uint64(len(raw)) || runs > tableBytes/5 {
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
	return GroupReader{base: base, remaining: runs, rowsLeft: rows, table: table, vectors: vectors, values: values}, nil
}

func (g *GroupReader) Next() (Run, error) {
	delta, n := binary.Varint(g.table)
	if n <= 0 || delta < 0 || delta > math.MaxUint32-int64(g.sid) {
		return Run{}, disk.ErrCorrupt
	}
	g.table = g.table[n:]
	var fields [4]uint64 // rows, timestamp offset/length, value length
	for i := range fields {
		v, n := binary.Uvarint(g.table)
		if n <= 0 {
			return Run{}, disk.ErrCorrupt
		}
		fields[i], g.table = v, g.table[n:]
	}
	rows, toff, tlen := fields[0], fields[1], fields[2]
	voff, vlen := g.valueOffset, fields[3]
	// 整条 run 会一次性解进 scratch；在展开时间向量或 QVC 列前先校验行数上限。
	if rows == 0 || rows > MergeGroupRows || rows > g.rowsLeft ||
		toff > uint64(len(g.vectors)) || tlen > uint64(len(g.vectors))-toff ||
		voff > uint64(len(g.values)) || vlen > uint64(len(g.values))-voff {
		return Run{}, disk.ErrCorrupt
	}
	if delta != 0 {
		g.order = disk.RunOrder{}
	}
	g.sid += uint32(delta)
	g.remaining--
	g.rowsLeft -= rows
	g.valueOffset = voff + vlen
	if g.remaining == 0 && (g.rowsLeft != 0 || len(g.table) != 0 || g.valueOffset != uint64(len(g.values))) {
		return Run{}, disk.ErrCorrupt
	}
	return Run{SID: g.sid, Rows: int(rows), Times: g.vectors[toff : toff+tlen], Values: g.values[voff : voff+vlen]}, nil
}

// FloatVisitor 接收借用的 scratch 切片，仅在下一次解码前有效。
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
	return decodeColumns(raw, filter, sid, kind, visit, s, math.MinInt64, math.MaxInt64, false)
}

// DecodeRange validates each matching run even if the range misses its rows.
// lastOnly emits at most the last matching row per run.
func DecodeRange(raw []byte, sid uint32, kind columncodec.Kind, start, end int64, lastOnly bool, visit ColumnVisitor, s *Scratch) error {
	return decodeColumns(raw, true, sid, kind, visit, s, start, end, lastOnly)
}

func decodeColumns(raw []byte, filter bool, sid uint32, kind columncodec.Kind, visit ColumnVisitor, s *Scratch, start, end int64, lastOnly bool) error {
	if IsShort(raw) {
		return s.decodeShort(raw, filter, sid, kind, visit, start, end, lastOnly)
	}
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
		ts, values, err := s.decodeRange(&g.order, g.base, run, kind, start, end, lastOnly)
		if err != nil {
			return err
		}
		if len(ts) > 0 {
			visit(run.SID, ts, values)
		}
	}
	return nil
}

func (s *Scratch) decodeRange(order *disk.RunOrder, base int64, run Run, kind columncodec.Kind, start, end int64, lastOnly bool) ([]int64, columncodec.Column, error) {
	s.TS = slices.Grow(s.TS[:0], run.Rows)
	lo, ts, err := order.DecodeWindow(run.Times, base, run.Rows, s.TS, start, end, lastOnly)
	if err != nil {
		return nil, columncodec.Column{}, err
	}
	hi := lo + len(ts)
	if len(ts) == run.Rows {
		s.TS = ts
	}
	if VariablePayload(kind) {
		col, err := DecodeDenseColumn(run.Values, run.Rows, kind)
		if err != nil {
			return nil, columncodec.Column{}, err
		}
		col.Text = col.Text[lo:hi]
		return ts, col, nil
	}
	words := s.ensureWords(run.Rows)
	if err := columncodec.DecodeDenseWindow(run.Values, kind, words, lo, hi); err != nil {
		return nil, columncodec.Column{}, fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
	}
	return ts, columncodec.Column{Kind: kind, Words: words[lo:hi]}, nil
}

func (s *Scratch) decodeTimes(order *disk.RunOrder, base int64, run Run) error {
	_, ts, err := order.DecodeWindow(run.Times, base, run.Rows, s.TS, math.MinInt64, math.MaxInt64, false)
	s.TS = ts
	return err
}

func (s *Scratch) ensureWords(rows int) []uint64 {
	if cap(s.words) < rows {
		// GroupReader 已保证单段行数不超过行组上限。
		s.words = make([]uint64, max(rows, min(2*cap(s.words), MergeGroupRows)))
	}
	return s.words[:rows]
}

func (s *Scratch) decodeWords(raw []byte, kind columncodec.Kind, rows int) ([]uint64, error) {
	if rows <= 0 || rows > MergeGroupRows {
		return nil, disk.ErrCorrupt
	}
	words := s.ensureWords(rows)
	if err := columncodec.DecodeDenseWords(raw, kind, words); err != nil {
		return nil, fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
	}
	return words, nil
}

func (g *GroupReader) More() bool  { return g.remaining > 0 }
func (g *GroupReader) Base() int64 { return g.base }
