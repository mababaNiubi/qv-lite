package engine

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

func TestWALRotationAfterCoveredFlush(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const rows, batch = 600_000, 1024
	buf := make([]Point, batch)
	for i := 0; i < rows; i += batch {
		pts := buf[:min(batch, rows-i)]
		for j := range pts {
			pts[j] = Point{"gauge", testBase + int64(i+j), float64(i + j)}
		}
		if err := db.WriteBatch(pts); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(testWALDir(dir), wal.SegmentName(1)))
	if err != nil || st.Size() < wal.CoveredRotateSize {
		t.Fatalf("WAL did not reach the covered rotation threshold: stat %v, error %v", st, err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	next := db.man.currentWatermark() + 1
	if got := filepath.Base(activeWALPath(db)); got != wal.SegmentName(next) {
		t.Errorf("new WAL after frame %d: got %s, want %s", next-1, got, wal.SegmentName(next))
	}
	if err := db.Write("gauge", testBase+rows, rows); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	db.abandon() // the last row can only be recovered from the new WAL
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.Query("gauge", testBase+rows-1, testBase+rows)
	want := []Sample{{testBase + rows - 1, rows - 1}, {testBase + rows, rows}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("rows on either side of rotation: got %v, %v; want %v", got, err, want)
	}
}

func TestCoveredWALSmallCheckpoint(t *testing.T) {
	dir := t.TempDir()
	o := Options{FlushInterval: -1, Sync: Synced}
	db, err := openTestTable(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	points := make([]Point, 32768)
	for i := range points {
		points[i] = Point{"gauge", int64(i + 1), float64(i)}
	}
	if err := db.WriteBatch(points); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	before := activeWALPath(db)
	st, err := os.Stat(before)
	if err != nil || st.Size() < 256<<10 || st.Size() >= 4<<20 {
		t.Fatalf("checkpoint fixture: %v %v", st, err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(before); !os.IsNotExist(err) {
		t.Fatalf("covered WAL remains after checkpoint: %v", err)
	}
	if err := db.Write("gauge", 32769, 99); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	db.abandon()
	reopened, err := openTestTable(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Query("gauge", 32768, 32769)
	if err != nil || !slices.Equal(got, []Sample{{32768, 32767}, {32769, 99}}) {
		t.Fatalf("after replay %v %v", got, err)
	}
}
