package engine

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func testCell(c qvp.Cell) string { return string(qvp.AppendCell(nil, c)) }
func testObject(values ...qvp.Cell) qvp.Cell {
	var b []byte
	for i, v := range values {
		b = qvp.AppendFieldCell(b, uint32(i+1), v)
	}
	return qvp.Cell{Kind: qvp.CellStruct, Text: string(b)}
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
	s.kind = qvp.Structure
	s.schemaRevision.Store(1)
	old := []string{
		testCell(testObject()),
		testCell(testObject(qvp.Cell{Kind: qvp.CellNull})),
		testCell(testObject(testObject())),
		testCell(testObject(testObject(qvp.Cell{Kind: qvp.CellNull}), qvp.Cell{Kind: qvp.CellUInt, Word: math.MaxUint64})),
	}
	// The additional field exists only on the new row. Its nested field
	// has the same local ID as one on the first nesting level.
	newRow := testCell(testObject(testObject(qvp.Cell{Kind: qvp.CellBool}), qvp.Cell{Kind: qvp.CellString, Text: "mode"}, qvp.Cell{Kind: qvp.CellFloat, Word: 1 << 63}))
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
	if err := a.addPayload(8, []int64{1, 2, 3, 4}, old); err != nil {
		t.Fatal(err)
	}
	pa := seal(a)
	s.schemaRevision.Store(2)
	b := s.newWriter(2, nil)
	if err := b.addPayload(8, []int64{4}, []string{newRow}); err != nil {
		t.Fatal(err)
	}
	pb := seal(b)
	db := &Table{parts: s}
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
