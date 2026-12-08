package engine

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func testCell(c cell) string { return string(appendCell(nil, c)) }
func testObject(values ...cell) cell {
	var b []byte
	for i, v := range values {
		b = appendFieldCell(b, uint32(i+1), v)
	}
	return cell{kind: cellStruct, text: string(b)}
}

func TestCompoundColumnScalarKindsAndBounds(t *testing.T) {
	check := func(rows []string, marker byte) []byte {
		t.Helper()
		enc := valueColumnEncoder{kind: compoundDynamic}
		b, err := enc.appendCompound(nil, rows, maxPartFrameRaw-128)
		if err != nil {
			t.Fatal(err)
		}
		_, n := binary.Uvarint(b[4:])
		if b[4+n] != marker {
			t.Fatalf("wire marker %d, want %d", b[4+n], marker)
		}
		c, err := decodeCompound(b, len(rows), compoundDynamic)
		if err != nil || !slices.Equal(c.Text, rows) {
			t.Fatalf("values changed: %v", err)
		}
		return b
	}
	first := testCell(cell{kind: cellUInt})
	high := testCell(cell{kind: cellUInt, word: 1 << 63})
	last := testCell(cell{kind: cellUInt, word: math.MaxUint64})
	check([]string{first, high, last}, cellUInt)
	rows := []string{first, testCell(cell{kind: cellInt, word: math.MaxUint64}), high, testCell(cell{kind: cellBool, word: 1}), last, testCell(cell{kind: cellString, text: ""}), testCell(cell{kind: cellFloat, word: math.Float64bits(-12.25)})}
	b := check(rows, mixedCells)
	b[4] = 1 // a dictionary or QVC column cannot expand beyond the declared total
	if _, err := decodeCompound(b, len(rows), compoundDynamic); !errors.Is(err, errCorrupt) {
		t.Fatalf("bad expansion: %v", err)
	}
}

func TestCompoundArchiveSchemaMerge(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "data"), 0755); err != nil {
		t.Fatal(err)
	}
	s, err := openPartStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	s.kind = compoundStructure
	s.schemaRevision.Store(1)
	old := []string{
		testCell(testObject()),
		testCell(testObject(cell{kind: cellNull})),
		testCell(testObject(testObject())),
		testCell(testObject(testObject(cell{kind: cellNull}), cell{kind: cellUInt, word: math.MaxUint64})),
	}
	// The additional field exists only on the new row. Its nested field
	// has the same local ID as one on the first nesting level.
	newRow := testCell(testObject(testObject(cell{kind: cellBool}), cell{kind: cellString, text: "mode"}, cell{kind: cellFloat, word: 1 << 63}))
	seal := func(w *partWriter) *part {
		t.Helper()
		if err := w.finish(); err != nil {
			t.Fatal(err)
		}
		p, err := w.seal()
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := s.newWriter(2, nil)
	if err := a.addText(8, []int64{1, 2, 3, 4}, old); err != nil {
		t.Fatal(err)
	}
	pa := seal(a)
	s.schemaRevision.Store(2)
	b := s.newWriter(2, nil)
	if err := b.addText(8, []int64{4}, []string{newRow}); err != nil {
		t.Fatal(err)
	}
	pb := seal(b)
	db := &DB{parts: s}
	p, _, err := db.mergeParts(2, []*part{pa, pb}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if p == nil {
		t.Fatal("short pending run was treated as an empty merge")
	}
	ref := partRef{Partition: p.pid, ID: p.id}
	p, err = s.open(ref)
	if err != nil {
		t.Fatal(err)
	}
	buf := new(readBuf)
	got, err := p.readText(8, 1, 4, nil, buf)
	if err != nil || len(got) != 4 {
		t.Fatalf("rows %d: %v", len(got), err)
	}
	old[3] = newRow
	for i, want := range old {
		if got[i].V != want {
			t.Fatalf("row %d changed field presence/type", i)
		}
	}
	s.schemaRevision.Store(1)
	if _, err = s.open(ref); err == nil || errors.Is(err, errCorrupt) {
		t.Fatalf("future schema allowed or marked corrupt: %v", err)
	}
}

func TestCompoundColumnWideFallback(t *testing.T) {
	var body []byte
	for id := uint32(1); len(body) < 120<<10; id++ {
		body = appendFieldCell(body, id, cell{kind: cellBool, word: uint64(id & 1)})
	}
	row := testCell(cell{kind: cellStruct, text: string(body)})
	enc := valueColumnEncoder{kind: compoundStructure}
	b, err := enc.appendCompound(nil, []string{row}, maxPartFrameRaw-128)
	if err != nil {
		t.Fatal(err)
	}
	_, n := binary.Uvarint(b[4:])
	if b[4+n] != packedCells || len(b) > maxPartFrameRaw-128 {
		t.Fatalf("wide row mode %d, bytes %d", b[4+n], len(b))
	}
	c, err := decodeCompound(b, 1, compoundStructure)
	if err != nil || len(c.Text) != 1 || c.Text[0] != row || c.Kind == columncodec.String {
		t.Fatalf("wide fallback: %v", err)
	}
	// Replace the first field ID by zero, leaving a correctly sized tuple.
	_, prefix := binary.Uvarint(b[4+n+1:])
	b[4+n+1+prefix+1] = 0
	if _, err = decodeCompound(b, 1, compoundStructure); !errors.Is(err, errCorrupt) {
		t.Fatalf("bad fallback field ID: %v", err)
	}
}

func TestCompoundColumnSparsePresenceAndNull(t *testing.T) {
	rows := make([]string, 130)
	for i := range rows {
		var body []byte
		if i == 0 || i == 129 {
			body = appendFieldCell(body, 3, cell{kind: cellUInt, word: math.MaxUint64})
		}
		if i%3 != 0 {
			v := cell{kind: cellNull}
			if i%4 == 0 {
				v = cell{kind: cellString, text: ""}
			}
			if i%5 == 0 {
				v = cell{kind: cellBool, word: 0}
			}
			body = appendFieldCell(body, 11, v)
		}
		rows[i] = testCell(cell{kind: cellStruct, text: string(body)})
	}
	enc := valueColumnEncoder{kind: compoundStructure}
	b, err := enc.appendCompound(nil, rows, maxPartFrameRaw-128)
	if err != nil {
		t.Fatal(err)
	}
	_, n := binary.Uvarint(b[4:])
	if b[4+n] != cellStruct {
		t.Fatal("sparse fixed structure fell back to tuples")
	}
	c, err := decodeCompound(b, len(rows), compoundStructure)
	if err != nil || !slices.Equal(c.Text, rows) {
		t.Fatalf("sparse field or null mismatch: %v", err)
	}
}
