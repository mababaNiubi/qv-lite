package engine

import (
	"testing"
)

// Interleaved timestamps and overwrites cross input frames and merged
// group boundaries. The winner on ties must be independent of heap shape.
func TestMergeInterleavedSeriesAcrossGroups(t *testing.T) {
	dir := t.TempDir()
	o := Options{MaxParts: 4, FlushInterval: -1}
	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const rows = 13003
	var model [rows]float64
	var exists [rows]bool
	for pass := range 5 {
		var batch []Point
		for ts := pass % 3; ts < rows; ts += 3 {
			v := float64(pass*rows + ts)
			batch = append(batch, Point{"dense", int64(ts), v}, Point{"mirror", int64(ts), -v})
			model[ts], exists[ts] = v, true
		}
		if err := db.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if db.Stats().Merges != 1 || db.PartCount() != 1 {
		t.Fatal("expected one merged extent")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"dense", "mirror"} {
		got, err := db.Query(tag, 0, rows-1)
		if err != nil || len(got) != rows {
			t.Fatalf("%s: got %d rows, %v", tag, len(got), err)
		}
		for ts, r := range got {
			v := model[ts]
			if tag == "mirror" {
				v = -v
			}
			if !exists[ts] || r != (Sample{int64(ts), v}) {
				t.Fatalf("%s[%d]=%v, want %v", tag, ts, r, v)
			}
		}
	}
}
