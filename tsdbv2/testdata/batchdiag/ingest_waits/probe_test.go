package tsdbv2

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type waitRun struct {
	Rows, Tags, Checked                    int
	Batch                                  int
	PartitionNS, MemtableBytes, FlushAgeNS int64
	IngestBlock, MaxParts                  int
	Start, Admitted, Flushed, Synced       int64
	Observation                            waitObservation
	SealCalls                              int
	Commit, SealedQueueWait                waitEvents
	Stats                                  Stats
	Layout                                 profileLayout
}

func history(t *testing.T, r *ring, stage string) waitEvents {
	t.Helper()
	if r.n > len(r.a) {
		t.Fatalf("%s history truncated at %d of %d", stage, len(r.a), r.n)
	}
	var events waitEvents
	for _, s := range r.spans() {
		events = append(events, waitEvent{stage, s.start, s.start + s.dur})
	}
	return events
}

func (r *waitRun) captureFlushes(t *testing.T, f *flushTiming) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	r.SealCalls = f.sealCalls
	r.Commit = history(t, &f.commits, "commit")
	r.SealedQueueWait = history(t, &f.waits, "sealed queue full")
}

func TestAutomaticSealWaits(t *testing.T) {
	job := os.Getenv("QV_WAIT_JOB")
	if job == "" {
		t.Skip("run the ingest_waits study driver")
	}
	d := panelData(t, "bdg-2017")
	opts := Options{PartitionInterval: 31 * 24 * time.Hour, Sync: Synced}
	root := filepath.Join(job, "db")
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	dbOpen := true
	defer func() {
		if dbOpen {
			_ = db.Close()
		}
	}()
	r := waitRun{
		Rows: len(d.points), Tags: len(d.tags), Batch: 512,
		PartitionNS: int64(db.opts.PartitionInterval), MemtableBytes: db.opts.MemtableBytes,
		FlushAgeNS: int64(db.opts.FlushInterval), IngestBlock: db.opts.IngestBlock, MaxParts: db.opts.MaxParts,
	}
	batches := (r.Rows + r.Batch - 1) / r.Batch
	observed = waitObservation{
		Admission: make(waitEvents, 0, batches),
		Worker:    make(waitEvents, 0, 6*batches), WAL: make(waitEvents, 0, 3*batches),
		QueueReleased: make([]int64, 0, batches),
	}
	r.Start = monotonicNanos()
	for i := 0; i < r.Rows; i += r.Batch {
		if err := db.WriteBatch(d.points[i:min(i+r.Batch, r.Rows)]); err != nil {
			t.Fatal(err)
		}
	}
	r.Admitted = monotonicNanos()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	r.Flushed = monotonicNanos()
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	r.Synced = monotonicNanos()
	r.Observation = observed
	r.Stats = db.Stats()
	r.captureFlushes(t, &db.ftiming)
	db.wal.mu.Lock()
	last := db.wal.nextSeq - 1
	db.wal.mu.Unlock()
	if db.man.currentWatermark() != last {
		t.Fatal("flush did not cover the last WAL frame")
	}

	finalizeProfile(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	dbOpen = false
	man, err := readManifest(filepath.Join(root, "MANIFEST"))
	if err != nil || man.tornAt >= 0 || man.watermark != last {
		t.Fatalf("invalid final manifest, err=%v", err)
	}
	if err := man.compact(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	dbOpen = true
	r.Layout = inspectFinal(t, db, false)
	r.Checked = verifyProfile(t, db, d)
	if r.Checked != r.Rows {
		t.Fatalf("verified %d of %d rows", r.Checked, r.Rows)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	dbOpen = false
	path := filepath.Join(job, "trace.json")
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(out).Encode(&r); err != nil {
		_ = out.Close()
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}
