package qvp

import (
	"encoding/binary"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

const (
	CellNull byte = iota
	CellInt
	CellUInt
	CellFloat
	CellBool
	CellString
	CellStruct
)

// A packed Cell is owned by an ingest block or memtable. When parsing,
// text borrows the immutable input; for a structure it is the field list.
type Cell struct {
	Kind byte
	Word uint64
	Text string
}

func PackedCellSize(c Cell) int {
	switch c.Kind {
	case CellInt, CellUInt, CellFloat:
		return 9
	case CellBool:
		return 2
	case CellString, CellStruct:
		return 1 + len(c.Text)
	default:
		return 1
	}
}

func AppendCell(dst []byte, c Cell) []byte {
	dst = append(dst, c.Kind)
	switch c.Kind {
	case CellInt, CellUInt, CellFloat:
		return binary.LittleEndian.AppendUint64(dst, c.Word)
	case CellBool:
		return append(dst, byte(c.Word))
	case CellString, CellStruct:
		return append(dst, c.Text...)
	}
	return dst
}

func ParseCell(src string) (Cell, error) {
	if len(src) == 0 {
		return Cell{}, disk.ErrCorrupt
	}
	c := Cell{Kind: src[0]}
	data := src[1:]
	switch c.Kind {
	case CellInt, CellUInt, CellFloat:
		if len(data) != 8 {
			return Cell{}, disk.ErrCorrupt
		}
		c.Word = binary.LittleEndian.Uint64([]byte(data))
		if c.Kind == CellFloat && (math.IsInf(math.Float64frombits(c.Word), 0) || math.IsNaN(math.Float64frombits(c.Word))) {
			return Cell{}, disk.ErrCorrupt
		}
	case CellBool:
		if len(data) != 1 || data[0] > 1 {
			return Cell{}, disk.ErrCorrupt
		}
		c.Word = uint64(data[0])
	case CellString:
		if len(data) > MaxTextBytes {
			return Cell{}, disk.ErrCorrupt
		}
		c.Text = data
	case CellStruct:
		if len(src) > MaxStructureBytes {
			return Cell{}, disk.ErrCorrupt
		}
		c.Text = data
	case CellNull:
		if len(data) != 0 {
			return Cell{}, disk.ErrCorrupt
		}
	default:
		return Cell{}, disk.ErrCorrupt
	}
	return c, nil
}

func AppendFieldCell(dst []byte, id uint32, c Cell) []byte {
	dst = binary.AppendUvarint(dst, uint64(id))
	dst = binary.AppendUvarint(dst, uint64(PackedCellSize(c)))
	return AppendCell(dst, c)
}

// IDs are strictly increasing within each object. Omitted IDs encode missing
// fields. An explicit null and an empty object both have their own Cell tag.
func WalkFields(body string, visit func(uint32, Cell) error) error {
	var last uint64
	for len(body) > 0 {
		id, n := binary.Uvarint([]byte(body[:min(len(body), binary.MaxVarintLen64)]))
		if n <= 0 || id <= last || id > math.MaxUint32 {
			return disk.ErrCorrupt
		}
		body = body[n:]
		size, n := binary.Uvarint([]byte(body[:min(len(body), binary.MaxVarintLen64)]))
		if n <= 0 || size == 0 || size > uint64(len(body)-n) {
			return disk.ErrCorrupt
		}
		body = body[n:]
		c, err := ParseCell(body[:size])
		if err != nil {
			return err
		}
		if err := visit(uint32(id), c); err != nil {
			return err
		}
		body = body[size:]
		last = id
	}
	return nil
}
