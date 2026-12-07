package tsdbv2

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"testing"
	"time"
)

type cpuWindow struct {
	Rows, Checked   int
	WallNS, OSCPUNS int64
	Stats           Stats
	Layout          profileLayout
}

// Profile only live ingestion. Loading the source, final compaction and
// checking reads can all cost more CPU than the code under study.
func profileWrites(t *testing.T, db *DB, points []Point, path string) (wall, cpu int64) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	runtime.GC()
	if err := pprof.StartCPUProfile(f); err != nil {
		t.Fatal(err)
	}
	defer pprof.StopCPUProfile()
	start, cpuStart := monotonicNanos(), cpuNanos()
	for i := 0; i < len(points); i += 512 {
		if err := db.WriteBatch(points[i:min(i+512, len(points))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	return monotonicNanos() - start, cpuNanos() - cpuStart
}

func TestFieldIngestCPU(t *testing.T) {
	root := os.Getenv("QV_CPU_JOB")
	if root == "" {
		t.Skip("use the ingest_cpu driver")
	}
	if runtime.GOOS != "windows" {
		t.Skip("the archived OS CPU comparison uses GetProcessTimes")
	}
	d := panelData(t, "bdg-2017")
	opts := Options{PartitionInterval: 31 * 24 * time.Hour, Sync: Synced}
	for i := 1; i <= 4; i++ {
		t.Run(fmt.Sprintf("window-%d", i), func(t *testing.T) {
			job := filepath.Join(root, fmt.Sprintf("window-%d", i))
			dbPath := filepath.Join(job, "db")
			db, err := Open(dbPath, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			r := cpuWindow{Rows: len(d.points)}
			r.WallNS, r.OSCPUNS = profileWrites(t, db, d.points, filepath.Join(job, "cpu.pprof"))
			r.Stats = db.Stats()
			db.wal.mu.Lock()
			last := db.wal.nextSeq - 1
			db.wal.mu.Unlock()
			if db.man.currentWatermark() != last {
				t.Fatal("incomplete WAL checkpoint")
			}
			finalizeProfile(t, db)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			man, err := readManifest(filepath.Join(dbPath, "MANIFEST"))
			if err != nil || man.tornAt >= 0 || man.watermark != last {
				t.Fatalf("final manifest: %v", err)
			}
			if err := man.compact(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(dbPath, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := reopened.Close(); err != nil {
					t.Error(err)
				}
			}()
			r.Layout = inspectFinal(t, reopened, false)
			r.Checked = verifyProfile(t, reopened, d)
			b, err := json.MarshalIndent(r, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(job, "window.json"), b, 0644); err != nil {
				t.Fatal(err)
			}
		})
	}
}
