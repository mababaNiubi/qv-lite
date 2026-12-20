package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// ingestProgress reads the hand-off counters under the lock.
func ingestProgress(db *DB) (seq, done uint64, pending int) {
	in := &db.ingest
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.seq, in.done, in.pending
}

// TestIngestBackpressure stalls the worker and keeps writing from several
// goroutines. The points in flight must stay bounded: a writer that would
// push the queue past its limit sleeps instead. Once the worker runs again,
// everything arrives exactly once and in order.
func TestIngestBackpressure(t *testing.T) {
	const writers, batches, batch, tagsPer, block = 4, 400, 50, 50, 256
	dir := t.TempDir()
	db, err := openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2, IngestBlock: block})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	release := make(chan struct{})
	var stalled sync.WaitGroup
	stalled.Add(1)
	var peak atomic.Int64
	var once sync.Once
	db.ingest.hook = func() {
		once.Do(stalled.Done)
		<-release
	}
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			pts := make([]Point, 0, batch)
			for b := 0; b < batches; b++ {
				pts = pts[:0]
				for k := 0; k < batch; k++ {
					pts = append(pts, Point{
						Tag:       fmt.Sprintf("w%d/tag/%03d", w, b%tagsPer),
						Timestamp: testBase + int64(b+1)*int64(time.Second),
						Value:     float64(b),
					})
				}
				if err := db.WriteBatch(pts); err != nil {
					errs <- err
					return
				}
				if _, _, p := ingestProgress(db); int64(p) > peak.Load() {
					peak.Store(int64(p))
				}
			}
		}(w)
	}
	// Let the writers fill the queue while the worker is held.
	stalled.Wait()
	time.Sleep(50 * time.Millisecond)
	_, _, held := ingestProgress(db)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// One block waiting, one being filled, one in the worker.
	if limit := int64(3 * block); int64(held) > limit || peak.Load() > limit {
		t.Errorf("%d points in flight at most (held %d); the bound is %d", peak.Load(), held, limit)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for w := 0; w < writers; w++ {
		for k := 0; k < tagsPer; k++ {
			tag := fmt.Sprintf("w%d/tag/%03d", w, k)
			got, err := db.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("%s: %v", tag, err)
			}
			if len(got) != batches/tagsPer {
				t.Fatalf("%s: %d rows, want %d", tag, len(got), batches/tagsPer)
			}
			for i, s := range got {
				// Rows of one tag are one batch apart: a lost batch or a
				// doubled one shows as a gap or as a repeat.
				if i > 0 && s.Tms-got[i-1].Tms != tagsPer*int64(time.Second) {
					t.Fatalf("%s: row %d is %d after the previous one, want %d", tag, i, s.Tms-got[i-1].Tms, tagsPer*int64(time.Second))
				}
			}
		}
	}
}

// TestIngestCloseCommitsPending hands over less than one block and closes
// without a Flush. Close must commit everything it accepted.
func TestIngestCloseCommitsPending(t *testing.T) {
	dir := t.TempDir()
	db, err := openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2, IngestBlock: 4096})
	if err != nil {
		t.Fatal(err)
	}
	const tags, rows = 40, 10
	tagsList, model := buildModel(tags, rows)
	// The worker is held from the first block on, so Close finds the rows
	// handed over but not yet dealt with.
	release := make(chan struct{})
	var stalled sync.WaitGroup
	stalled.Add(1)
	var once sync.Once
	db.ingest.hook = func() {
		once.Do(stalled.Done)
		<-release
	}
	writePolled(t, db, tagsList, model, 64)
	stalled.Wait()
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) while the worker was still held", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := db.Write("x", 1, 1); !errors.Is(err, ErrClosed) {
		t.Errorf("write after Close: %v, want ErrClosed", err)
	}
	db, err = openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	checkReadBack(t, db, tagsList, model, "reopened after Close without Flush")
}

// TestIngestCrashKeepsBatchesWhole writes without waiting and crashes the
// process's stand-in right away. Whatever survived must be a prefix of
// what was written, batch by batch: a batch is either whole or gone.
func TestIngestCrashKeepsBatchesWhole(t *testing.T) {
	dir := t.TempDir()
	db, err := openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2, IngestBlock: 4096})
	if err != nil {
		t.Fatal(err)
	}
	const tags, batches = 30, 600
	var pts []Point
	for b := 0; b < batches; b++ {
		for k := 0; k < tags; k++ {
			pts = append(pts, Point{Tag: fmt.Sprintf("plant/sensor/%08d", k), Timestamp: testBase + int64(b+1)*int64(time.Second), Value: float64(b)})
		}
	}
	for start := 0; start < len(pts); start += tags {
		if err := db.WriteBatch(pts[start : start+tags]); err != nil {
			t.Fatal(err)
		}
	}
	db.abandon()
	db, err = openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rows := -1
	for k := 0; k < tags; k++ {
		got, err := db.Query(fmt.Sprintf("plant/sensor/%08d", k), 0, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		if rows < 0 {
			rows = len(got)
			t.Logf("%d of %d batches survived the crash", rows, batches)
		}
		if len(got) != rows {
			t.Fatalf("tag %d has %d rows, the others %d: a batch was torn", k, len(got), rows)
		}
		for i, s := range got {
			if s.Tms != testBase+int64(i+1)*int64(time.Second) || s.V != float64(i) {
				t.Fatalf("tag %d row %d: %v is not the %dth batch", k, i, s, i)
			}
		}
	}
}

// TestIngestWALErrorSurfaces breaks the WAL file under the worker. The
// batch that hits it has been accepted already, so the error must come out
// of the calls that follow, and Close must not report success.
func TestIngestWALErrorSurfaces(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Write("plant/sensor/00000000", testBase, 1); err != nil {
		t.Fatal(err)
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	// A preexisting next segment makes the next append's rotation fail.
	db.shared.owner.journal.wal.SetSegmentBytes(1)
	if err := os.WriteFile(filepath.Join(db.shared.owner.dir, "wal", wal.SegmentName(db.write.active.maxSeq+1)), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := db.Write("plant/sensor/00000000", testBase+1, 2); err != nil {
		t.Fatalf("the batch that hits the broken WAL is accepted first: %v", err)
	}
	if _, err := db.Query("plant/sensor/00000000", 0, 1<<62); err == nil {
		t.Error("a query waits for that batch and reports the WAL error, got nil")
	}
	if err := db.Write("plant/sensor/00000000", testBase+2, 3); err == nil {
		t.Error("a later WriteBatch reports the WAL error, got nil")
	}
	if err := db.Flush(); err == nil {
		t.Error("Flush reports the WAL error, got nil")
	}
	if err := db.Close(); err == nil {
		t.Error("Close reports the WAL error, got nil")
	}
}

// TestIngestCrashDropsQueued holds the worker, keeps writing until a block
// is waiting for it, then crashes. Nothing of what was accepted but not
// written survives, and a writer blocked on the queue is refused. What is
// on disk is still whole batches, the same for every series.
func TestIngestCrashDropsQueued(t *testing.T) {
	dir := t.TempDir()
	db, err := openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2, IngestBlock: 256})
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var stalled sync.WaitGroup
	var once sync.Once
	stalled.Add(1)
	db.ingest.hook = func() {
		once.Do(stalled.Done)
		<-release
	}
	const tags, batches = 16, 64
	done := make(chan error, 1)
	go func() {
		pts := make([]Point, tags)
		for b := 0; b < batches; b++ {
			for k := range pts {
				pts[k] = Point{Tag: fmt.Sprintf("plant/sensor/%08d", k), Timestamp: testBase + int64(b+1)*int64(time.Second), Value: float64(b)}
			}
			if err := db.WriteBatch(pts); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	stalled.Wait() // the worker holds the first block and will not take another
	crashed := make(chan struct{})
	go func() {
		db.abandon()
		close(crashed)
	}()
	time.Sleep(20 * time.Millisecond) // the crash is on its way: writers are refused from now on
	close(release)
	<-crashed
	if err := <-done; err != nil && !errors.Is(err, ErrClosed) {
		t.Fatalf("writer: %v", err)
	}
	db, err = openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rows := -1
	for k := 0; k < tags; k++ {
		got, err := db.Query(fmt.Sprintf("plant/sensor/%08d", k), 0, 1<<62)
		if err != nil && !errors.Is(err, ErrTagNotFound) {
			t.Fatal(err)
		}
		if rows < 0 {
			rows = len(got)
			t.Logf("%d of %d batches survived the crash", rows, batches)
		}
		if len(got) != rows || rows > 16 {
			t.Fatalf("tag %d has %d rows, the others %d; no more than one block of 16 batches was in the worker's hands", k, len(got), rows)
		}
		for i, s := range got {
			if s.Tms != testBase+int64(i+1)*int64(time.Second) || s.V != float64(i) {
				t.Fatalf("tag %d row %d: %v is not the %dth batch", k, i, s, i)
			}
		}
	}
}
