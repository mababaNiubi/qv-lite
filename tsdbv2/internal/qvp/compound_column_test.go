package qvp

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

func testCell(c Cell) string { return string(AppendCell(nil, c)) }
func testObject(values ...Cell) Cell {
	var b []byte
	for i, v := range values {
		b = AppendFieldCell(b, uint32(i+1), v)
	}
	return Cell{Kind: CellStruct, Text: string(b)}
}

func TestCompoundColumnScalarKindsAndBounds(t *testing.T) {
	check := func(rows []string, marker byte) []byte {
		t.Helper()
		enc := columnEncoder{kind: Dynamic}
		b, err := enc.appendCompound(nil, rows, FrameLimit-128)
		if err != nil {
			t.Fatal(err)
		}
		_, n := binary.Uvarint(b[4:])
		if b[4+n] != marker {
			t.Fatalf("wire marker %d, want %d", b[4+n], marker)
		}
		c, err := DecodeCompound(b, len(rows), Dynamic)
		if err != nil || !slices.Equal(c.Text, rows) {
			t.Fatalf("values changed: %v", err)
		}
		return b
	}
	first := testCell(Cell{Kind: CellUInt})
	high := testCell(Cell{Kind: CellUInt, Word: 1 << 63})
	last := testCell(Cell{Kind: CellUInt, Word: math.MaxUint64})
	check([]string{first, high, last}, CellUInt)
	rows := []string{first, testCell(Cell{Kind: CellInt, Word: math.MaxUint64}), high, testCell(Cell{Kind: CellBool, Word: 1}), last, testCell(Cell{Kind: CellString, Text: ""}), testCell(Cell{Kind: CellFloat, Word: math.Float64bits(-12.25)})}
	b := check(rows, mixedCells)
	b[4] = 1 // a dictionary or QVC column cannot expand beyond the declared total
	if _, err := DecodeCompound(b, len(rows), Dynamic); !errors.Is(err, disk.ErrCorrupt) {
		t.Fatalf("bad expansion: %v", err)
	}
}

func TestCompoundColumnWideFallback(t *testing.T) {
	var body []byte
	for id := uint32(1); len(body) < 120<<10; id++ {
		body = AppendFieldCell(body, id, Cell{Kind: CellBool, Word: uint64(id & 1)})
	}
	row := testCell(Cell{Kind: CellStruct, Text: string(body)})
	enc := columnEncoder{kind: Structure}
	b, err := enc.appendCompound(nil, []string{row}, FrameLimit-128)
	if err != nil {
		t.Fatal(err)
	}
	_, n := binary.Uvarint(b[4:])
	if b[4+n] != packedCells || len(b) > FrameLimit-128 {
		t.Fatalf("wide row mode %d, bytes %d", b[4+n], len(b))
	}
	c, err := DecodeCompound(b, 1, Structure)
	if err != nil || len(c.Text) != 1 || c.Text[0] != row || c.Kind == columncodec.String {
		t.Fatalf("wide fallback: %v", err)
	}
	// Replace the first field ID by zero, leaving a correctly sized tuple.
	_, prefix := binary.Uvarint(b[4+n+1:])
	b[4+n+1+prefix+1] = 0
	if _, err = DecodeCompound(b, 1, Structure); !errors.Is(err, disk.ErrCorrupt) {
		t.Fatalf("bad fallback field ID: %v", err)
	}
}

func TestCompoundColumnSparsePresenceAndNull(t *testing.T) {
	rows := make([]string, 130)
	for i := range rows {
		var body []byte
		if i == 0 || i == 129 {
			body = AppendFieldCell(body, 3, Cell{Kind: CellUInt, Word: math.MaxUint64})
		}
		if i%3 != 0 {
			v := Cell{Kind: CellNull}
			if i%4 == 0 {
				v = Cell{Kind: CellString, Text: ""}
			}
			if i%5 == 0 {
				v = Cell{Kind: CellBool, Word: 0}
			}
			body = AppendFieldCell(body, 11, v)
		}
		rows[i] = testCell(Cell{Kind: CellStruct, Text: string(body)})
	}
	enc := columnEncoder{kind: Structure}
	b, err := enc.appendCompound(nil, rows, FrameLimit-128)
	if err != nil {
		t.Fatal(err)
	}
	_, n := binary.Uvarint(b[4:])
	if b[4+n] != CellStruct {
		t.Fatal("sparse fixed structure fell back to tuples")
	}
	c, err := DecodeCompound(b, len(rows), Structure)
	if err != nil || !slices.Equal(c.Text, rows) {
		t.Fatalf("sparse field or null mismatch: %v", err)
	}
}
