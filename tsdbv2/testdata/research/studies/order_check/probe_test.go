package tsdbv2

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
)

// Run the real queue, WAL and flush. The existing worker probe pins its OS
// thread in both builds so thread cycles distinguish execution from waiting.
func TestOrderWriteCost(t *testing.T) {
	job := os.Getenv("QV_ORDER_JOB")
	if job == "" {
		t.Skip("use the order_check driver")
	}
	d := panelData(t, "bdg-2017")
	width := 512
	switch os.Getenv("QV_ORDER_CASE") {
	case "field":
	case "single":
		width = 1
		d.points = d.points[:1<<20]
		oneArrivalSeries(t, d)
	case "backfill":
		width = 8192
		slices.Reverse(d.points)
	default:
		t.Fatal("unknown order workload")
	}
	root := filepath.Join(job, "db")
	opts := Options{PartitionInterval: 31 * 24 * time.Hour, Sync: Synced}
	db, err := openProfiled(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	runtime.GC()
	start, cpu := monotonicNanos(), cpuNanos()
	for i := 0; i < len(d.points); i += width {
		if err := db.WriteBatch(d.points[i:min(i+width, len(d.points))]); err != nil {
			t.Fatal(err)
		}
	}
	admitNS := monotonicNanos() - start
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	wallNS, cpuNS := monotonicNanos()-start, cpuNanos()-cpu
	loopCycles := db.ingest.profile.loopCycles.Load()
	stats := db.Stats()
	layout, checked := verifyArrivalArchive(t, db, root, opts, d)
	reads := make(map[string]clockReads)
	for _, family := range []string{"four", "latest", "long"} {
		reads[family] = readClockWorkload(t, root, opts, d, family)
	}
	writeArrivalResult(t, filepath.Join(job, "result.json"), map[string]any{
		"Rows": len(d.points), "Checked": checked, "Batch": width, "AdmitNS": admitNS,
		"WallNS": wallNS, "CPUNS": cpuNS, "LoopCycles": loopCycles, "Stats": stats, "Reads": reads,
		"Layout": map[string]any{"ArchiveBytes": layout.ArchiveBytes, "Parts": layout.Parts},
	})
}
