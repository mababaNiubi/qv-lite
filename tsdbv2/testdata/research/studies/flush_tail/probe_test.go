package tsdbv2

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestFlushTailWindow(t *testing.T) {
	job := os.Getenv("QV_TAIL_JOB")
	if job == "" {
		t.Skip("use the flush_tail driver")
	}
	data := panelData(t, "bdg-2017")
	opts := Options{PartitionInterval: 31 * 24 * time.Hour, Sync: Synced}
	root := filepath.Join(job, "db")
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	trace := &tailTrace{}
	activeTail.Store(trace)
	defer activeTail.Store(nil)
	stages := [...]string{
		StepSealed: "begin", StepPartsWritten: "images_ready", StepPartsRenamed: "archives_ready",
		StepManifestCommitted: "manifest_ready", StepSnapshotSwapped: "published", StepWALTruncated: "wal_retired",
	}
	db.CommitHook = func(step CommitStep) error {
		recordTailEdge(stages[step])
		return nil
	}
	runtime.GC()
	trace.Start = monotonicNanos()
	for i := 0; i < len(data.points); i += 512 {
		if err := db.WriteBatch(data.points[i:min(i+512, len(data.points))]); err != nil {
			t.Fatal(err)
		}
	}
	trace.Admitted = monotonicNanos()
	cpu := cpuNanos()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	trace.Flushed = monotonicNanos()
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	trace.Synced = monotonicNanos()
	trace.TailCPUNS = cpuNanos() - cpu
	activeTail.Store(nil)

	// The existing engine ring measures the entire commit, including the
	// merge check and deferred cleanup after the final public commit hook.
	db.ftiming.mu.Lock()
	spans := db.ftiming.commits.spans()
	total := db.ftiming.commitsAll
	db.ftiming.mu.Unlock()
	if len(spans) != total || len(spans) != len(trace.Tables) {
		t.Fatalf("incomplete commit history: %d spans, %d commits, %d tables", len(spans), total, len(trace.Tables))
	}
	for i, span := range spans {
		trace.Tables[i].Start, trace.Tables[i].End = span.start, span.start+span.dur
	}
	stats := db.Stats()
	layout, checked := verifyArrivalArchive(t, db, root, opts, data)
	writeArrivalResult(t, filepath.Join(job, "result.json"), map[string]any{
		"Trace": trace, "Rows": len(data.points), "Tags": len(data.tags), "Checked": checked, "Stats": stats,
		"Layout": map[string]any{"Parts": layout.Parts, "ArchiveBytes": layout.ArchiveBytes},
	})
}
