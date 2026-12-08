package engine

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

func TestWALRotationAfterCoveredFlush(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	db, err := Open(dir, opts)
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
	st, err := os.Stat(filepath.Join(dir, "wal", wal.SegmentName(1)))
	if err != nil || st.Size() < wal.CoveredRotateSize {
		t.Fatalf("WAL did not reach the covered rotation threshold: stat %v, error %v", st, err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	const next = (rows+batch-1)/batch + 1
	if got := filepath.Base(activeWALPath(db.wal)); got != wal.SegmentName(next) {
		t.Errorf("new WAL after frame %d: got %s, want %s", next-1, got, wal.SegmentName(next))
	}
	if err := db.Write("gauge", testBase+rows, rows); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	db.abandon() // the last row can only be recovered from the new WAL
	reopened, err := Open(dir, opts)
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

func TestWALRotationReopensLegacyEmptySegment(t *testing.T) {
	dir := t.TempDir()
	w, err := openWAL(dir, wal.DefaultSegmentBytes, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// A covered rotation in an older database left an empty segment named
	// 1, even though the manifest already covers frames through 586.
	w, err = openWAL(dir, wal.DefaultSegmentBytes, 586, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if got := filepath.Base(activeWALPath(w)); got != wal.SegmentName(587) {
		t.Fatalf("first segment for new frames after recovery: got %s, want %s", got, wal.SegmentName(587))
	}
}

// A worker hand-off can contain several frames. Segment names and headers
// identify the first frame, even when the size limit is crossed on reopen.
func TestWALRotationAfterReopen(t *testing.T) {
	dir := t.TempDir()
	var replayed []int64
	open := func() *wal.Log {
		t.Helper()
		w, err := openWAL(dir, wal.HeaderSize+1, 0, func(_ uint32, ts int64, _ float64) {
			replayed = append(replayed, ts)
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		return w
	}
	appendFrames := func(w *wal.Log, first, last uint64) error {
		var frames []byte
		var f frameBuilder
		for seq := first; seq <= last; seq++ {
			f.reset(int64(seq), 1)
			f.add(0, int64(seq), false, 0, float64(seq))
			frames = f.finish(frames, seq, 0)
		}
		return w.Append(frames, last)
	}
	w := open()
	if err := appendFrames(w, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	if err := appendFrames(w, 2, 3); err != nil {
		t.Fatal(err)
	}
	second := filepath.Join(dir, wal.SegmentName(2))
	data, err := os.ReadFile(second)
	if err != nil || len(data) < wal.HeaderSize || binary.LittleEndian.Uint64(data[8:]) != 2 {
		t.Errorf("expected a segment starting at frame 2 after reopen: %v", err)
	}
	if err := appendFrames(w, 4, 5); err != nil {
		t.Fatal(err)
	}
	if got := filepath.Base(activeWALPath(w)); got != wal.SegmentName(4) {
		t.Errorf("multi-frame rotation: got %s, want %s", got, wal.SegmentName(4))
	}
	// A closed segment still holds uncommitted frames. If it cannot be
	// synced, syncing only the newest segment must not report success.
	first := filepath.Join(dir, wal.SegmentName(1))
	if err := os.Rename(first, first+".held"); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("sync without the first unsynced segment: %v", err)
	}
	if err := os.Rename(first+".held", first); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	replayed = nil
	w = open()
	if !slices.Equal(replayed, []int64{1, 2, 3, 4, 5}) {
		t.Fatalf("replayed %v", replayed)
	}
	// A colliding name must fail without overwriting the existing file.
	collision := filepath.Join(dir, wal.SegmentName(6))
	if err := os.WriteFile(collision, []byte("existing segment"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := appendFrames(w, 6, 6); !errors.Is(err, os.ErrExist) {
		t.Errorf("rotation over existing segment: got %v, want ErrExist", err)
	}
	if data, err := os.ReadFile(collision); err != nil || string(data) != "existing segment" {
		t.Errorf("existing segment was changed: %q, %v", data, err)
	}
}

func TestCoveredWALSmallCheckpoint(t *testing.T) {
	dir := t.TempDir()
	o := Options{FlushInterval: -1, Sync: Synced}
	db, err := Open(dir, o)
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
	before := activeWALPath(db.wal)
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
	reopened, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Query("gauge", 32768, 32769)
	if err != nil || !slices.Equal(got, []Sample{{32768, 32767}, {32769, 99}}) {
		t.Fatalf("after replay %v %v", got, err)
	}
}

func activeWALPath(log *wal.Log) string {
	path, _, _ := log.State()
	return path
}
