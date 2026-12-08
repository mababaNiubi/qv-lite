package engine

import (
	"archive/zip"
	"math"
	"os"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// cf62e93 wrote the table using FloatPrecision 2. The first extent has
// a compressed v3 directory, the second a plain v2 directory with -0.
func TestMergeOldQVCPartsIntoFrameTicks(t *testing.T) {
	fixture, err := zip.OpenReader("testdata/qvp2-v2-v3.zip")
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.Close()
	dir := t.TempDir()
	if err := os.CopyFS(dir, fixture); err != nil {
		t.Fatal(err)
	}
	opts := Options{FloatPrecision: 2, FlushInterval: -1, MaxParts: 2}
	openDB := func() *DB {
		db, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	const n = 256 * 512
	check := func(db *DB, overwritten bool) {
		t.Helper()
		rows, err := db.Query("sensor", 0, n)
		if err != nil || len(rows) != n+1 {
			t.Fatalf("read %d rows: %v", len(rows), err)
		}
		for i, row := range rows {
			want := float64(i) / 100
			if i == n {
				want = math.Copysign(0, -1)
			}
			if overwritten && i == 3 {
				want = -42.25
			}
			if row.Tms != int64(i) || math.Float64bits(row.V) != math.Float64bits(want) {
				t.Fatalf("row %d has time %d and value %016x, want %016x", i, row.Tms, math.Float64bits(row.V), math.Float64bits(want))
			}
		}
	}
	db := openDB()
	if db.PartCount() != 2 {
		t.Fatalf("expected two historical extents, got %d", db.PartCount())
	}
	check(db, false)
	if err := db.Write("sensor", 3, -42.25); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if db.PartCount() != 1 || db.Stats().Merges != 1 {
		t.Fatal("new extent and both historical extents should have merged")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openDB()
	var header [5]byte
	if _, err := reopened.view.current.Load().parts[0].f.ReadAt(header[:], 0); err != nil || header[4] != qvp.FloatVersion {
		t.Fatalf("merged QVP2 version %d: %v", header[4], err)
	}
	check(reopened, true)
}
