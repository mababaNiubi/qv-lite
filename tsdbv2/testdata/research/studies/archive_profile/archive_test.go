package tsdbv2

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

type profileResult struct {
	Name                                                string
	Batch, Rows, Tags, Checked                          int
	WriteFlushUS, FinalizeUS                            int64
	Layout                                              profileLayout
	Window, FirstLatest, UncachedWindow, UncachedLatest profileReads
}

// Writers have drained. MaxParts is read under mergeMu by the production
// merger. For this private table only, force even a single flushed extent
// through its final writer. Each merge publishes and retires normally.
func finalizeProfile(t *testing.T, db *DB) {
	db.mergeMu.Lock()
	defer db.mergeMu.Unlock()
	limit := db.opts.MaxParts
	defer func() { db.opts.MaxParts = limit }()
	db.opts.MaxParts = 0
	s := db.acquire()
	var pids []uint64
	for _, p := range s.parts {
		pids = append(pids, p.pid)
	}
	db.release(s)
	slices.Sort(pids)
	for _, pid := range slices.Compact(pids) {
		if err := db.mergeIfNeededLocked(pid); err != nil {
			t.Fatal(err)
		}
	}
}

func measureProfile(t *testing.T, name string, d *profileData, batch int, root string) profileResult {
	opts := Options{FlushInterval: -1, PartitionInterval: 31 * 24 * time.Hour, Sync: Synced, MemtableBytes: 2 << 20, MaxParts: 4}
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	res := profileResult{Name: name, Batch: batch, Tags: len(d.tags), Rows: len(d.points)}
	start := time.Now()
	for i := 0; i < len(d.points); i += batch {
		if err := db.WriteBatch(d.points[i:min(len(d.points), i+batch)]); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	res.WriteFlushUS = time.Since(start).Microseconds()
	db.wal.mu.Lock()
	last := db.wal.nextSeq - 1
	db.wal.mu.Unlock()
	if last != db.man.currentWatermark() {
		t.Fatal("checkpoint does not cover all WAL frames")
	}
	start = time.Now()
	finalizeProfile(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	man, err := readManifest(filepath.Join(root, "MANIFEST"))
	if err != nil || man.tornAt >= 0 || man.watermark != last {
		t.Fatal("final manifest", err)
	}
	if err := man.compact(); err != nil {
		t.Fatal(err)
	}
	res.FinalizeUS = time.Since(start).Microseconds()
	db, err = Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	details := batch == 512
	res.Layout = inspectFinal(t, db, details)
	res.Checked = verifyProfile(t, db, d)
	if res.Checked != res.Rows || details && res.Layout.Rows != res.Rows {
		t.Fatal("final rows", res)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if details {
		res.Window = profileQueries(t, root, opts, d, false)
		res.FirstLatest = profileQueries(t, root, opts, d, true)
		opts.FrameCacheBytes = -1
		res.UncachedWindow = profileQueries(t, root, opts, d, false)
		res.UncachedLatest = profileQueries(t, root, opts, d, true)
	}
	return res
}

func TestArchiveProfile(t *testing.T) {
	out := os.Getenv("QV_PROFILE_OUTPUT")
	if out == "" {
		t.Skip("run the archive_profile driver")
	}
	for _, name := range []string{"building-all", "buoy-bundle", "short-sync", "short-gaps", "ett-held"} {
		t.Run(name, func(t *testing.T) {
			var d *profileData
			switch name {
			case "short-sync", "short-gaps":
				d = shortSeriesData(t, name == "short-gaps")
			default:
				d = panelData(t, name)
			}
			for _, batch := range []int{1, 512, 8192} {
				job := filepath.Join(out, fmt.Sprintf("%s-%d", name, batch))
				if err := os.Mkdir(job, 0755); err != nil {
					t.Fatal(err)
				}
				res := measureProfile(t, name, d, batch, filepath.Join(job, "db"))
				b, err := json.Marshal(res)
				if err == nil {
					err = os.WriteFile(filepath.Join(job, "result.json"), b, 0644)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
