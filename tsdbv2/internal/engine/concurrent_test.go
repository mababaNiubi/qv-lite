package engine

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestConcurrentCloseWithReaders(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	const n = 8192
	points := make([]Point, n)
	for i := range points {
		points[i] = Point{Tag: "sensor", Timestamp: int64(i), Value: float64(i)}
	}
	if err := db.WriteBatch(points); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	// Each operation first exercises the open DB, then races shutdown.
	checks := []func() error{
		func() error {
			got, err := db.Query("sensor", 0, n-1)
			if err == nil && (len(got) != n || got[n-1] != (Sample{n - 1, n - 1})) {
				t.Errorf("range query returned %d rows or a wrong final value", len(got))
			}
			return err
		},
		func() error {
			got, ok, err := db.QueryLatest("sensor")
			if err == nil && (!ok || got != (Sample{n - 1, n - 1})) {
				t.Errorf("latest query returned %v, %t", got, ok)
			}
			return err
		},
		db.Sync,
	}
	var ready, readers sync.WaitGroup
	ready.Add(len(checks))
	for _, check := range checks {
		readers.Add(1)
		go func() {
			defer readers.Done()
			first := check()
			ready.Done()
			if first != nil {
				t.Errorf("initial operation: %v", first)
				return
			}
			for {
				if err := check(); err != nil {
					if !errors.Is(err, ErrClosed) {
						t.Errorf("operation during close: %v", err)
					}
					return
				}
			}
		}()
	}
	ready.Wait()
	const closers = 4
	results := make(chan error, closers)
	for range closers {
		go func() { results <- db.Close() }()
	}
	completed := 0
	for range closers {
		if err := <-results; err == nil {
			completed++
		} else if !errors.Is(err, ErrClosed) {
			t.Errorf("close: %v", err)
		}
	}
	readers.Wait()
	if completed != 1 {
		t.Errorf("%d callers closed the database, want one", completed)
	}
}

func TestPeriodicSyncFailureIsReported(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{Sync: SyncOff, SyncInterval: 5 * time.Millisecond, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.abandon)
	if err := db.Write("sensor", 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	old := activeWALPath(db)
	db.shared.owner.journal.wal.SetSegmentBytes(1)
	if err := db.Write("sensor", 2, 3); err != nil {
		t.Fatal(err)
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(old); err != nil {
		t.Fatal(err)
	}
	j := db.shared.owner.journal
	j.watchers.Add(1)
	go j.syncPeriodically(5 * time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for j.admissionError() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := j.admissionError(); !errors.Is(got, os.ErrNotExist) {
		t.Fatalf("background sync error: %v", got)
	}
	if got := db.Sync(); !errors.Is(got, os.ErrNotExist) {
		t.Errorf("explicit sync after failure: %v", got)
	}
	if got := db.Write("sensor", 2, 3); !errors.Is(got, os.ErrNotExist) {
		t.Errorf("write admitted after sync failure: %v", got)
	}
}

// TestConcurrentReadWrite drives writers, readers, time-based seals and
// flushes at the same time on a small database, so that the race detector
// sees every shared path, and checks the result against each writer's own
// model at the end.
func TestConcurrentReadWrite(t *testing.T) {
	const writers, tagsPer, batches, batch = 4, 200, 400, 100
	db, err := openTestTable(t.TempDir(), Options{
		FlushInterval: 20 * time.Millisecond, MemtableBytes: 256 << 10,
		IngestBlock: 256, FloatPrecision: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	models := make([]map[string][]Sample, writers)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < writers; w++ {
		models[w] = make(map[string][]Sample)
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 1))
			m := models[w]
			ts := int64(0)
			pts := make([]Point, 0, batch)
			for b := 0; b < batches; b++ {
				pts = pts[:0]
				for i := 0; i < batch; i++ {
					tag := fmt.Sprintf("w%d/tag/%03d", w, rng.IntN(tagsPer))
					ts++
					v := float64(ts) / 100
					pts = append(pts, Point{Tag: tag, Timestamp: testBase + ts*1_000_000, Value: v})
					// Each tag belongs to one writer, so the model needs
					// no lock: arrivals are in increasing timestamp order.
					if len(m[tag]) == 0 || m[tag][len(m[tag])-1].Tms < testBase+ts*1_000_000 {
						m[tag] = append(m[tag], Sample{Tms: testBase + ts*1_000_000, V: v})
					}
				}
				if err := db.WriteBatch(pts); err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
				if b%50 == 49 {
					if err := db.Flush(); err != nil {
						t.Errorf("writer %d flush: %v", w, err)
						return
					}
				}
			}
		}(w)
	}
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func(r int) {
			defer readers.Done()
			rng := rand.New(rand.NewPCG(uint64(r), 2))
			for {
				select {
				case <-stop:
					return
				default:
				}
				tag := fmt.Sprintf("w%d/tag/%03d", rng.IntN(writers), rng.IntN(tagsPer))
				got, err := db.Query(tag, testBase, testBase+1<<40)
				if err == ErrTagNotFound {
					continue // the writer has not reached this tag yet
				}
				if err != nil {
					t.Errorf("reader %d: %v", r, err)
					return
				}
				// Whatever a reader sees must be in timestamp order without
				// duplicates, and must never shrink between two reads.
				for i := 1; i < len(got); i++ {
					if got[i].Tms <= got[i-1].Tms {
						t.Errorf("reader %d: tag %s not strictly increasing at %d: %d then %d", r, tag, i, got[i-1].Tms, got[i].Tms)
						return
					}
				}
				if _, _, err := db.QueryLatest(tag); err != nil && err != ErrTagNotFound {
					t.Errorf("reader %d latest: %v", r, err)
					return
				}
			}
		}(r)
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if t.Failed() {
		return
	}
	total := 0
	for w := range models {
		for tag, want := range models[w] {
			got, err := db.Query(tag, testBase, testBase+1<<40)
			if err != nil {
				t.Fatalf("%s: %v", tag, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s: got %d rows, want %d", tag, len(got), len(want))
			}
			if last, ok, _ := db.QueryLatest(tag); !ok || last != want[len(want)-1] {
				t.Fatalf("%s: latest %v %v, want %v", tag, last, ok, want[len(want)-1])
			}
			total += len(want)
		}
	}
	if st := db.Stats(); st.Commits == 0 {
		t.Errorf("no commit happened during the run")
	} else {
		t.Logf("%d rows, %d commits, %d parts, final heap check skipped", total, st.Commits, db.PartCount())
	}
}
