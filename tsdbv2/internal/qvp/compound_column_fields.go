package qvp

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// Deeply nested legal rows use the packed fallback. This caps the transient
// cost of reconstructing nested column buffers without limiting user schemas.
const maxColumnarDepth = 32

type fieldCells struct {
	present, valid []int // valid positions are relative to the present list
	values         []Cell
}

func (b *compoundBuilder) fields(objects []Cell, depth int) error {
	if depth >= maxColumnarDepth {
		b.full = true
		return nil
	}
	if len(objects) == 1 {
		return b.singleObject(objects[0], depth)
	}
	fields := make(map[uint32]*fieldCells)
	var keys []uint32
	for row, obj := range objects {
		var previous uint32
		err := WalkFields(obj.Text, func(id uint32, v Cell) error {
			if id <= previous {
				return disk.ErrCorrupt
			}
			previous = id
			f := fields[id]
			if f == nil {
				f = new(fieldCells)
				fields[id] = f
				keys = append(keys, id)
			}
			if v.Kind != CellNull {
				f.valid = append(f.valid, len(f.present))
				f.values = append(f.values, v)
			}
			f.present = append(f.present, row)
			return nil
		})
		if err != nil {
			return err
		}
	}
	slices.Sort(keys)
	b.out = binary.AppendUvarint(b.out, uint64(len(keys)))
	prev := uint32(0)
	for _, id := range keys {
		f := fields[id]
		b.out = binary.AppendUvarint(b.out, uint64(id-prev))
		prev = id
		b.out = appendRowPositions(b.out, len(objects), f.present)
		b.out = appendRowPositions(b.out, len(f.present), f.valid)
		if len(f.values) > 0 {
			if err := b.node(f.values, depth+1); err != nil {
				return err
			}
		}
		if b.full || len(b.out) >= b.limit {
			b.full = true
			return nil
		}
	}
	return nil
}

// Field IDs are already ordered. A single wide row needs neither a field
// map nor a sort. Its minimum wire size can prove that encoding thousands
// of one-value QVC columns would exceed the remaining frame capacity.
func (b *compoundBuilder) singleObject(object Cell, depth int) error {
	count, lower := 0, 1
	err := WalkFields(object.Text, func(_ uint32, c Cell) error {
		count++
		lower += 3 // field delta, dense presence and validity counts
		if c.Kind == CellStruct {
			lower += 2
		} else if c.Kind != CellNull {
			lower += 13
		} // kind, u32 length, minimum QVC header
		return nil
	})
	if err != nil {
		return err
	}
	if lower > b.limit-len(b.out) {
		b.full = true
		return nil
	}
	b.out = binary.AppendUvarint(b.out, uint64(count))
	var prev uint32
	return WalkFields(object.Text, func(id uint32, c Cell) error {
		if b.full {
			return nil
		}
		b.out = binary.AppendUvarint(b.out, uint64(id-prev))
		prev = id
		b.out = append(b.out, 1) // one present row
		if c.Kind == CellNull {
			b.out = append(b.out, 0)
			return nil
		}
		b.out = append(b.out, 1)
		return b.node([]Cell{c}, depth+1)
	})
}

func (r *compoundReader) fields(n, depth int) ([]Cell, error) {
	if depth >= maxColumnarDepth || r.charge(n) != nil {
		return nil, disk.ErrCorrupt
	} // one packed structure tag per row
	num, err := r.count(min(len(r.data)/3, r.budget/3))
	if err != nil {
		return nil, err
	}
	bodies := make([][]byte, n)
	var id uint32
	for range num {
		delta, nbytes := binary.Uvarint(r.data)
		if nbytes <= 0 || delta == 0 || delta > uint64(math.MaxUint32-id) {
			return nil, disk.ErrCorrupt
		}
		id += uint32(delta)
		r.data = r.data[nbytes:]
		present, err := r.positions(n)
		if err != nil || len(present) == 0 {
			return nil, disk.ErrCorrupt
		}
		valid, err := r.positions(len(present))
		if err != nil {
			return nil, err
		}
		var values []Cell
		if len(valid) > 0 {
			values, err = r.node(len(valid), depth+1)
			if err != nil {
				return nil, err
			}
		}
		j := 0
		for i, row := range present {
			v := Cell{Kind: CellNull}
			if j < len(valid) && valid[j] == i {
				v = values[j]
				j++
			} else if err := r.charge(PackedCellSize(v)); err != nil {
				return nil, err
			}
			header := uvarintBytes(uint64(id)) + uvarintBytes(uint64(PackedCellSize(v)))
			if err := r.charge(header); err != nil {
				return nil, err
			}
			bodies[row] = AppendFieldCell(bodies[row], id, v)
		}
	}
	out := make([]Cell, n)
	for i := range out {
		out[i] = Cell{Kind: CellStruct, Text: string(bodies[i])}
	}
	return out, nil
}

func uvarintBytes(v uint64) int { return max(1, (bits.Len64(v)+6)/7) }

// Empty and full sets need only a count. Otherwise encode the cheaper
// of row gaps and a bitmap; the number of present rows bounds decoding.
func appendRowPositions(dst []byte, total int, rows []int) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(rows)))
	if len(rows) == 0 || len(rows) == total {
		return dst
	}
	bytes := 0
	prev := -1
	for _, row := range rows {
		bytes += uvarintBytes(uint64(row - prev - 1))
		prev = row
	}
	if bytes < (total+7)/8 {
		dst = append(dst, 1)
		prev = -1
		for _, row := range rows {
			dst = binary.AppendUvarint(dst, uint64(row-prev-1))
			prev = row
		}
		return dst
	}
	dst = append(dst, 0)
	at := len(dst)
	dst = append(dst, make([]byte, (total+7)/8)...)
	for _, row := range rows {
		dst[at+row/8] |= 1 << uint(row&7)
	}
	return dst
}

func (r *compoundReader) positions(total int) ([]int, error) {
	n, err := r.count(total)
	if err != nil || n == 0 {
		return nil, err
	}
	rows := make([]int, 0, n)
	if n == total {
		for i := range total {
			rows = append(rows, i)
		}
		return rows, nil
	}
	marker, err := r.take(1)
	if err != nil {
		return nil, err
	}
	switch marker[0] {
	case 0:
		mask, err := r.take((total + 7) / 8)
		if err != nil {
			return nil, err
		}
		if total%8 != 0 && mask[len(mask)-1]>>uint(total%8) != 0 {
			return nil, disk.ErrCorrupt
		}
		for i := range total {
			if mask[i/8]&(1<<uint(i&7)) != 0 {
				rows = append(rows, i)
			}
		}
		if len(rows) != n {
			return nil, disk.ErrCorrupt
		}
	case 1:
		next := 0
		for range n {
			if next >= total {
				return nil, disk.ErrCorrupt
			}
			gap, err := r.count(total - next - 1)
			if err != nil {
				return nil, err
			}
			next += gap
			rows = append(rows, next)
			next++
		}
	default:
		return nil, disk.ErrCorrupt
	}
	return rows, nil
}
