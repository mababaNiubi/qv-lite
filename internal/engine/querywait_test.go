package engine

import (
	"os"
	"slices"
	"testing"
	"time"
)

// TestQueryWait says where a query's latency goes while a writer keeps the
// worker busy: in waiting for the worker to catch up with the batches
// handed over so far, which is the read-your-writes barrier, or in the
// read that follows, which is the query itself plus the scheduler. It
// also reports how many points were waiting when each query began. The
// writer runs flat out, so the queue is always full: this is the worst
// case for the barrier, and the p99 of it is the tail the design's gate
// is about. Enable with QV2_AB=1.
func TestQueryWait(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	type scenario struct {
		name  string
		tags  int
		block int
	}
	scenarios := []scenario{
		{"single", 1, 2048},
		{"single", 1, 512},
		{"10000", 10000, 2048},
	}
	t.Logf("%-8s %-6s | %9s %9s | %9s %9s | %9s %9s | %s", "scenario", "block", "wait p50", "wait p99", "read p50", "read p99", "all p50", "all p99", "waiting points at the start: p50 p99 max; writer ns per point")
	for _, sc := range scenarios {
		pts := abWorkload(sc.tags, 8_000_000, 0, false)
		db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, ingestBlockRows: sc.block})
		if err != nil {
			t.Fatal(err)
		}
		// Some data first, so the query has a part to read and a series to
		// find.
		batch := make([]Point, 0, 256)
		qs := abBase + int64(500_000)*int64(time.Millisecond)
		for _, p := range pts[:1_000_000] {
			batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.TS, Value: p.val})
			if len(batch) == 256 {
				if err := db.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
				batch = batch[:0]
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		stop := make(chan struct{})
		written := make(chan int, 1)
		go func() {
			n := 0
			for {
				select {
				case <-stop:
					written <- n
					return
				default:
				}
				for _, p := range pts[2_000_000 : 2_000_000+256] {
					batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.TS, Value: p.val})
				}
				if err := db.WriteBatch(batch); err != nil {
					written <- n
					return
				}
				n += len(batch)
				batch = batch[:0]
			}
		}()
		var waits, reads, all []time.Duration
		var pending []int
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
			db.ingest.mu.Lock()
			waiting := db.ingest.pending
			db.ingest.mu.Unlock()
			t0 := monotonicNanos()
			if err := db.waitIngest(); err != nil {
				t.Fatal(err)
			}
			t1 := monotonicNanos()
			rows, err := db.Query(abTags[0], qs, qs+int64(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			_ = rows
			t2 := monotonicNanos()
			waits = append(waits, time.Duration(t1-t0))
			reads = append(reads, time.Duration(t2-t1))
			all = append(all, time.Duration(t2-t0))
			pending = append(pending, waiting)
		}
		close(stop)
		n := <-written
		slices.Sort(waits)
		slices.Sort(reads)
		slices.Sort(all)
		slices.Sort(pending)
		ms := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e6 }
		p := func(v []time.Duration, q float64) float64 { return ms(v[int(q*float64(len(v)-1))]) }
		pi := func(q float64) int { return pending[int(q*float64(len(pending)-1))] }
		t.Logf("%-8s %6d | %9.3f %9.3f | %9.3f %9.3f | %9.3f %9.3f | %6d %6d %6d; %.0f  (n=%d)",
			sc.name, sc.block, p(waits, 0.50), p(waits, 0.99), p(reads, 0.50), p(reads, 0.99), p(all, 0.50), p(all, 0.99),
			pi(0.50), pi(0.99), pending[len(pending)-1], float64(3e9)/float64(max(n, 1)), len(all))
		db.abandon()
	}
}
