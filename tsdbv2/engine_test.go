package tsdbv2

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

var testBase = int64(1_700_000_000_000_000_000)

// buildModel returns tags and their expected rows: every tag is polled rows
// times, one sample per second, all tags at the same instants. Values are
// what a table with two decimals stores.
func buildModel(series, rows int) (tags []string, model [][]Sample) {
	tags = make([]string, series)
	model = make([][]Sample, series)
	for i := range tags {
		tags[i] = fmt.Sprintf("plant/sensor/%08d", i)
		model[i] = make([]Sample, rows)
		for k := 0; k < rows; k++ {
			v := math.Round(float64(i*rows+k)*0.01*100) / 100
			model[i][k] = Sample{Tms: testBase + int64(k)*int64(time.Second), V: v}
		}
	}
	return tags, model
}

// writePolled writes the whole model the way a poller does: cycle by
// cycle, one sample per tag, in batches.
func writePolled(t *testing.T, db *DB, tags []string, model [][]Sample, batch int) {
	t.Helper()
	writePolledRange(t, db, tags, model, 0, len(model[0]), batch)
}

// writePolledRange writes the poll cycles [from, to) of the model.
func writePolledRange(t *testing.T, db *DB, tags []string, model [][]Sample, from, to, batch int) {
	t.Helper()
	b := make([]Point, 0, batch)
	for k := from; k < to; k++ {
		for i, tag := range tags {
			b = append(b, Point{Tag: tag, Timestamp: model[i][k].Tms, Value: float64(i*len(model[i])+k) * 0.01})
			if len(b) == cap(b) {
				if err := db.WriteBatch(b); err != nil {
					t.Fatalf("write: %v", err)
				}
				b = b[:0]
			}
		}
	}
	if err := db.WriteBatch(b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func checkReadBack(t *testing.T, db *DB, tags []string, model [][]Sample, stage string) {
	t.Helper()
	for i, tag := range tags {
		got, err := db.Query(tag, math.MinInt64, math.MaxInt64)
		if err != nil {
			t.Fatalf("%s: tag %d: %v", stage, i, err)
		}
		if !slices.Equal(got, model[i]) {
			t.Fatalf("%s: tag %d: got %d rows, want %d; got[0:3] %v want[0:3] %v", stage, i, len(got), len(model[i]), got[:min(3, len(got))], model[i][:min(3, len(model[i]))])
		}
	}
}

func walFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func partFiles(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	root := filepath.Join(dir, "data")
	parts, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range parts {
		files, err := os.ReadDir(filepath.Join(root, p.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			names = append(names, p.Name()+"/"+f.Name())
		}
	}
	return names
}

// TestWriteFlushReadBack covers the whole path with three shapes: one dense
// series spanning several row groups, many sparse series sharing row
// groups, and something in between. Every tag must read back identically
// from the memtable, from the part and after a reopen.
func TestWriteFlushReadBack(t *testing.T) {
	scenarios := []struct {
		name         string
		series, rows int
		batch        int
	}{
		{"dense", 1, 9000, 256},
		{"sparse", 3000, 3, 256},
		{"mixed", 400, 40, 1000},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1, FloatPrecision: 2}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			tags, model := buildModel(sc.series, sc.rows)
			writePolled(t, db, tags, model, sc.batch)
			checkReadBack(t, db, tags, model, "memtable")

			if err := db.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
			// One part per hourly partition the rows touch.
			wantParts := int(model[0][len(model[0])-1].Tms-testBase)/3600_000_000_000 + 1
			if n := db.PartCount(); n != wantParts {
				t.Errorf("after flush: %d parts, want %d", n, wantParts)
			}
			if st := db.Stats(); st.Commits != 1 || st.PartsWritten != wantParts {
				t.Errorf("stats: %d commits, %d parts written; want 1 and %d", st.Commits, st.PartsWritten, wantParts)
			}
			checkReadBack(t, db, tags, model, "part")
			files := partFiles(t, dir)
			if len(files) != wantParts {
				t.Errorf("part directory holds %v", files)
			}
			for _, f := range files {
				if filepath.Ext(f) != ".part" {
					t.Errorf("unexpected file %s", f)
				}
			}

			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			db, err = Open(dir, opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			checkReadBack(t, db, tags, model, "reopened")
			for i, tag := range tags {
				got, ok, err := db.QueryLatest(tag)
				if err != nil || !ok || got != model[i][len(model[i])-1] {
					t.Fatalf("latest of tag %d after reopen: %v %v %v", i, got, ok, err)
				}
			}
		})
	}
}
