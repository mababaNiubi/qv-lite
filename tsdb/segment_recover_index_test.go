package tsdb

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// A crash can leave committed blocks whose .idx sidecar was never written.
// Recovery must rebuild those indexes before the first flush; otherwise that
// flush persists a sidecar covering only its own new blocks and every later
// open treats the pre-crash blocks as nonexistent.
func TestReopenRebuildsMissingSegmentIndex(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		Path:           dir,
		MaxSegmentSize: 128, // rotate every flush so the data spans several segments
		WalConfig:      WalConfig{MaxFileSize: 256, MaxBufferBatchSize: 128},
	}
	base := time.Now().Add(-time.Hour).UnixNano()

	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	const oldPoints = 200
	for i := 0; i < oldPoints; i++ {
		if ok, werr := db.Write("", "old", base+int64(i)*1000, variant.NewInt64(int64(i))); werr != nil || !ok {
			t.Fatalf("old write %d: ok=%v err=%v", i, ok, werr)
		}
	}
	churn(t, db, "k", base+10_000_000, 40)
	oldEnd := base + int64(oldPoints-1)*1000
	if pts, qerr := db.QueryAll("", "old", base-1, oldEnd+1, nil); qerr != nil || len(pts) != oldPoints {
		t.Fatalf("before close: %d points err=%v, want %d", len(pts), qerr, oldPoints)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash that lost the sidecars: keep the .tsb data files.
	sidecars, err := filepath.Glob(filepath.Join(dir, "default", "data", "*.idx"))
	if err != nil {
		t.Fatal(err)
	}
	if len(sidecars) == 0 {
		t.Fatal("probe setup: expected at least one .idx sidecar")
	}
	for _, path := range sidecars {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}

	// Reopen and run normally: recovery must rebuild the missing indexes, and
	// the flush below must persist a complete one.
	db2, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// Every segment that holds blocks must have a rebuilt in-memory index:
	// only the last one is covered by the last-point inspection.
	if table, ok := db2.ssTables.Load(DefaultTableName); ok {
		dataDir := filepath.Join(dir, "default", "data")
		withData := 0
		table.segments.Range(func(seg, _ FileSegment) bool {
			st, serr := os.Stat(filepath.Join(dataDir, filepath.Base(seg.path())))
			if serr != nil || st.Size() <= segmentHeaderRawSize {
				return true
			}
			withData++
			if len(seg.GetIndex().Blocks) == 0 {
				t.Errorf("segment %s has data but no rebuilt index", filepath.Base(seg.path()))
			}
			return true
		})
		if withData < 2 {
			t.Fatalf("probe setup: want at least 2 data segments, got %d", withData)
		}
	}
	if pts, qerr := db2.QueryAll("", "old", base-1, oldEnd+1, nil); qerr != nil || len(pts) != oldPoints {
		t.Fatalf("after recovery: %d points err=%v, want %d", len(pts), qerr, oldPoints)
	}
	for i := 0; i < oldPoints; i++ {
		if ok, werr := db2.Write("", "new", base+int64(i)*1000+500, variant.NewInt64(int64(i))); werr != nil || !ok {
			t.Fatalf("new write %d: ok=%v err=%v", i, ok, werr)
		}
	}
	churn(t, db2, "k2", base+20_000_000, 40)
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	// The second reopen loads the persisted sidecar; the pre-crash points must
	// still be visible through a narrow historical range.
	db3, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db3.Close() }()
	pts, err := db3.QueryAll("", "old", base-1, oldEnd+1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(pts) != oldPoints {
		t.Fatalf("after second reopen: %d of %d pre-crash points visible", len(pts), oldPoints)
	}
	for i, p := range pts {
		if v, _ := p.V.AsInt64(); p.Tms != base+int64(i)*1000 || v != int64(i) {
			t.Fatalf("point %d = {%d %d}, want {%d %d}", i, p.Tms, v, base+int64(i)*1000, i)
		}
	}
}
