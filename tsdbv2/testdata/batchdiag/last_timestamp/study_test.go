package tsdbv2

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
	"unsafe"
)

func writeArrivalResult(t *testing.T, path string, result any) {
	t.Helper()
	data, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
}

func TestArrivalHeap(t *testing.T) {
	path := os.Getenv("QV_ARRIVAL_HEAP")
	if path == "" {
		t.Skip("use the last_timestamp driver")
	}
	const count = 100_000
	series := make([]series, count)
	for i := range series {
		series[i].id = uint32(i + 1)
	}
	m := newMemtable()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range series {
		b := m.buffer(&series[i], true)
		b.wrows = append(b.wrows, row{1, 1})
		b.rows = b.wrows
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	slots := 0
	for _, chunk := range m.bufs.chunks {
		slots += len(chunk)
	}
	runtime.KeepAlive(m)
	runtime.KeepAlive(series)
	writeArrivalResult(t, path, map[string]int64{
		"Series": count, "AllocatedSlots": int64(slots), "BufferBytes": int64(unsafe.Sizeof(seriesBuf{})),
		"SlotBytes": int64(unsafe.Sizeof(seriesSlot{})), "HeapBytes": int64(after.HeapAlloc) - int64(before.HeapAlloc),
	})
}

// Preserve the panel's order, values and hour boundaries. Within each hour
// give each point its own timestamp so none disappear through deduplication.
func oneArrivalSeries(t *testing.T, d *profileData) {
	rows := make([]Sample, len(d.points))
	var last int64 = -1
	var offset int64
	for i := range d.points {
		p := &d.points[i]
		if last != p.Timestamp {
			last, offset = p.Timestamp, 0
		}
		p.Tag, p.Timestamp = "single", last+offset
		if i > 0 && p.Timestamp <= rows[i-1].Tms {
			t.Fatal("constructed timestamps are not strictly increasing", i)
		}
		rows[i] = Sample{p.Timestamp, p.Value}
		offset++
	}
	d.tags, d.series = []string{"single"}, [][]Sample{rows}
}

func TestArrivalStudy(t *testing.T) {
	job := os.Getenv("QV_ARRIVAL_JOB")
	if job == "" {
		t.Skip("use the last_timestamp driver")
	}
	d := panelData(t, "bdg-2017")
	switch os.Getenv("QV_ARRIVAL_WORKLOAD") {
	case "single":
		oneArrivalSeries(t, d)
	case "field":
	default:
		t.Fatal("unknown workload")
	}
	opts := Options{PartitionInterval: 31 * 24 * time.Hour, Sync: Synced}
	root := filepath.Join(job, "db")
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	runtime.GC()
	start, cpu := monotonicNanos(), cpuNanos()
	for i := 0; i < len(d.points); i += 512 {
		if err := db.WriteBatch(d.points[i:min(i+512, len(d.points))]); err != nil {
			t.Fatal(err)
		}
	}
	admit := monotonicNanos() - start
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	wall, cpu := monotonicNanos()-start, cpuNanos()-cpu
	blocks, loop, stats := db.arrivalBlocks, db.arrivalLoopNS, db.Stats()
	layout, checked := verifyArrivalArchive(t, db, root, opts, d)
	reads := make(map[string]clockReads)
	for _, family := range []string{"four", "latest", "long"} {
		reads[family] = readClockWorkload(t, root, opts, d, family)
	}
	writeArrivalResult(t, filepath.Join(job, "result.json"), map[string]any{
		"Rows": len(d.points), "Tags": len(d.tags), "Checked": checked, "Stats": stats,
		"AdmitNS": admit, "WallNS": wall, "CPUNS": cpu, "Blocks": blocks, "LoopNS": loop,
		"Layout": map[string]any{"ArchiveBytes": layout.ArchiveBytes, "Parts": layout.Parts, "Frames": layout.Frames},
		"Reads":  reads,
	})
}

func verifyArrivalArchive(t *testing.T, db *DB, root string, opts Options, d *profileData) (profileLayout, int) {
	t.Helper()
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
	man, err := readManifest(filepath.Join(root, "MANIFEST"))
	if err != nil || man.tornAt >= 0 || man.watermark != last {
		t.Fatal("invalid final checkpoint", err)
	}
	if err := man.compact(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	layout := inspectFinal(t, reopened, false)
	checked := verifyProfile(t, reopened, d)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	return layout, checked
}
