package qvp

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

const (
	compoundRunMagic = "QCX1"
	mixedCells       = 0xfe
	packedCells      = 0xff
)

// The logical tag remains separate from the physical column kind. Int64 QVC
// accepts every 64-bit word, including the high half of the unsigned range.
func physicalCellKind(k byte) columncodec.Kind {
	switch k {
	case CellInt, CellUInt:
		return columncodec.Int64
	case CellFloat:
		return columncodec.Float64
	case CellBool:
		return columncodec.Bool
	case CellString:
		return columncodec.String
	default:
		return 0
	}
}

func validRootCell(kind columncodec.Kind, tag byte) bool {
	if kind == Structure {
		return tag == CellStruct
	}
	return kind == Dynamic && physicalCellKind(tag) != 0
}

// The input strings are canonical WAL cells. Columnize all regular runs.
// An unusually wide structure can have more column headers than a frame fits.
// The bounded tuple form is reversible and keeps the extent readable.
func (e *columnEncoder) appendCompound(dst []byte, rows []string, room int) ([]byte, error) {
	cells := make([]Cell, len(rows))
	total := 0
	for i, row := range rows {
		if len(row) > PayloadLimit(e.kind) {
			return dst, disk.ErrCorrupt
		}
		v, err := ParseCell(row)
		if err != nil || !validRootCell(e.kind, v.Kind) {
			return dst, disk.ErrCorrupt
		}
		cells[i] = v
		total += len(row)
	}
	if len(cells) == 0 || total > max(GroupTarget, PayloadLimit(e.kind)) {
		return dst, disk.ErrCorrupt
	}
	start := len(dst)
	dst = append(dst, compoundRunMagic...)
	dst = binary.AppendUvarint(dst, uint64(total))
	header := len(dst)
	b := compoundBuilder{out: dst, limit: start + room, codec: &e.encoder}
	err := b.node(cells, 0)
	if err != nil {
		return dst[:start], err
	}
	if !b.full && len(b.out) <= b.limit {
		return b.out, nil
	}
	dst = append(b.out[:header], packedCells)
	for i, row := range rows {
		if err := ValidatePackedTree(cells[i]); err != nil {
			return dst[:start], err
		}
		dst = binary.AppendUvarint(dst, uint64(len(row)))
		dst = append(dst, row...)
	}
	if len(dst) > b.limit {
		return dst[:start], fmt.Errorf("compound archive run exceeds frame budget")
	}
	return dst, nil
}

type compoundBuilder struct {
	out   []byte
	limit int
	full  bool
	codec *columncodec.Encoder
}

func (b *compoundBuilder) node(values []Cell, depth int) error {
	if len(values) == 0 {
		return disk.ErrCorrupt
	}
	if len(b.out) >= b.limit {
		b.full = true
		return nil
	}
	first := values[0].Kind
	mixed := false
	for _, c := range values {
		if c.Kind != first {
			mixed = true
			break
		}
	}
	if !mixed {
		b.out = append(b.out, first)
		return b.lane(first, values, depth)
	}
	b.out = append(b.out, mixedCells)
	pos := len(b.out)
	b.out = append(b.out, make([]byte, (len(values)+1)/2)...)
	var lanes [16][]Cell
	for i, c := range values {
		if c.Kind >= 16 {
			return disk.ErrCorrupt
		}
		b.out[pos+i/2] |= c.Kind << uint((i&1)*4)
		lanes[c.Kind] = append(lanes[c.Kind], c)
	}
	for k, rows := range lanes {
		if len(rows) > 0 {
			if err := b.lane(byte(k), rows, depth); err != nil {
				return err
			}
			if b.full {
				break
			}
		}
	}
	return nil
}

func (b *compoundBuilder) lane(kind byte, values []Cell, depth int) error {
	if kind == CellStruct {
		return b.fields(values, depth)
	}
	// Null is stored by the field validity stream, not a scalar column.
	q := columncodec.Column{Kind: physicalCellKind(kind)}
	if q.Kind == 0 {
		return disk.ErrCorrupt
	}
	if kind == CellString {
		q.Text = make([]string, len(values))
		for i, v := range values {
			q.Text[i] = v.Text
		}
	} else {
		q.Words = make([]uint64, len(values))
		for i, v := range values {
			q.Words[i] = v.Word
		}
	}
	at := len(b.out)
	b.out = append(b.out, 0, 0, 0, 0)
	out, err := b.codec.Append(b.out, q, columncodec.Options{})
	if err != nil {
		return err
	}
	b.out = out
	binary.LittleEndian.PutUint32(b.out[at:], uint32(len(out)-at-4))
	b.full = len(out) > b.limit
	return nil
}

type compoundReader struct {
	data []byte
	// Charge every reconstructed tag, value and field header before copying
	// it. A tiny corrupt dictionary cannot expand into a large array of rows.
	budget int
}

func (r *compoundReader) count(limit int) (int, error) {
	n, k := binary.Uvarint(r.data)
	if k <= 0 || n > uint64(limit) {
		return 0, disk.ErrCorrupt
	}
	r.data = r.data[k:]
	return int(n), nil
}
func (r *compoundReader) take(n int) ([]byte, error) {
	if n < 0 || n > len(r.data) {
		return nil, disk.ErrCorrupt
	}
	b := r.data[:n]
	r.data = r.data[n:]
	return b, nil
}
func (r *compoundReader) charge(n int) error {
	if n < 0 || n > r.budget {
		return disk.ErrCorrupt
	}
	r.budget -= n
	return nil
}

func DecodeCompound(data []byte, count int, kind columncodec.Kind) (columncodec.Column, error) {
	if count <= 0 || count > MergeGroupRows || len(data) < len(compoundRunMagic) || string(data[:4]) != compoundRunMagic {
		return columncodec.Column{}, disk.ErrCorrupt
	}
	r := compoundReader{data: data[4:]}
	total, err := r.count(max(GroupTarget, PayloadLimit(kind)))
	if err != nil || len(r.data) == 0 {
		return columncodec.Column{}, disk.ErrCorrupt
	}
	r.budget = total
	out := columncodec.Column{Kind: kind, Text: make([]string, count)}
	if r.data[0] == packedCells {
		r.data = r.data[1:]
		for i := range out.Text {
			size, err := r.count(PayloadLimit(kind))
			if err != nil || r.charge(size) != nil {
				return columncodec.Column{}, disk.ErrCorrupt
			}
			raw, err := r.take(size)
			if err != nil {
				return columncodec.Column{}, err
			}
			row := string(raw)
			v, err := ParseCell(row)
			if err != nil || !validRootCell(kind, v.Kind) || ValidatePackedTree(v) != nil {
				return columncodec.Column{}, disk.ErrCorrupt
			}
			out.Text[i] = row
		}
	} else {
		cells, err := r.node(count, 0)
		if err != nil {
			return columncodec.Column{}, err
		}
		var scratch []byte
		for i, v := range cells {
			if !validRootCell(kind, v.Kind) || PackedCellSize(v) > PayloadLimit(kind) {
				return columncodec.Column{}, disk.ErrCorrupt
			}
			scratch = AppendCell(scratch[:0], v)
			out.Text[i] = string(scratch)
		}
	}
	if r.budget != 0 || len(r.data) != 0 {
		return columncodec.Column{}, disk.ErrCorrupt
	}
	return out, nil
}

func (r *compoundReader) node(n, depth int) ([]Cell, error) {
	if n <= 0 || n > r.budget || depth > maxColumnarDepth {
		return nil, disk.ErrCorrupt
	}
	marker, err := r.take(1)
	if err != nil {
		return nil, err
	}
	if marker[0] != mixedCells {
		return r.lane(marker[0], n, depth)
	}
	tags, err := r.take((n + 1) / 2)
	if err != nil || n%2 == 1 && tags[len(tags)-1]>>4 != 0 {
		return nil, disk.ErrCorrupt
	}
	var counts [16]int
	for i := range n {
		counts[(tags[i/2]>>uint((i&1)*4))&15]++
	}
	var lanes [16][]Cell
	for k, num := range counts {
		if num > 0 {
			lane, err := r.lane(byte(k), num, depth)
			if err != nil {
				return nil, err
			}
			lanes[k] = lane
		}
	}
	out := make([]Cell, n)
	for i := range out {
		k := (tags[i/2] >> uint((i&1)*4)) & 15
		out[i], lanes[k] = lanes[k][0], lanes[k][1:]
	}
	return out, nil
}

func (r *compoundReader) lane(kind byte, n, depth int) ([]Cell, error) {
	if kind == CellStruct {
		return r.fields(n, depth)
	}
	pk := physicalCellKind(kind)
	if pk == 0 {
		return nil, disk.ErrCorrupt
	}
	length, err := r.take(4)
	if err != nil {
		return nil, err
	}
	size := binary.LittleEndian.Uint32(length)
	if uint64(size) > math.MaxInt {
		return nil, disk.ErrCorrupt
	}
	data, err := r.take(int(size))
	if err != nil {
		return nil, err
	}
	q, err := DecodeDenseColumn(data, n, pk)
	if err != nil {
		return nil, err
	}
	out := make([]Cell, n)
	for i := range out {
		v := Cell{Kind: kind}
		if pk == columncodec.String {
			v.Text = q.Text[i]
		} else {
			v.Word = q.Words[i]
			if kind == CellFloat {
				f := math.Float64frombits(v.Word)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return nil, disk.ErrCorrupt
				}
			}
		}
		if err := r.charge(PackedCellSize(v)); err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// Validate tuple fallback rows before exposing their fields. The stack holds
// views into the input, so a deeply nested object does not copy its envelope.
func ValidatePackedTree(root Cell) error {
	if root.Kind != CellStruct {
		return nil
	}
	type item struct {
		body  string
		depth int
	}
	stack := []item{{root.Text, 0}}
	for len(stack) > 0 {
		curr := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if curr.depth > MaxStructureDepth {
			return disk.ErrCorrupt
		}
		if err := WalkFields(curr.body, func(_ uint32, c Cell) error {
			if c.Kind == CellStruct {
				stack = append(stack, item{c.Text, curr.depth + 1})
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
