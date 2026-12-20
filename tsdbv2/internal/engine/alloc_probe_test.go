package engine

import (
	"os"
	"runtime"
	"testing"
	"time"
)

// TestPartReadAlloc reports what one part.read allocates for a dense
// series, through a fresh read buffer each time and through a reused one,
// and the same read through db.Query. A read of a thousand rows that
// allocates hundreds of kilobytes puts a garbage collection on the
// query's thread every few queries, which showed as latency that none of
// the read's steps accounted for. Enable with QV2_AB=1.
func TestPartReadAlloc(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	pts := abWorkload(1, 1_000_000, 0, false)
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer db.abandon()
	batch := make([]Point, 0, 256)
	for start := 0; start+256 <= len(pts); start += 256 {
		batch = batch[:0]
		for _, p := range pts[start : start+256] {
			batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.TS, Value: p.val})
		}
		if err := db.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	snap := db.acquire()
	p := snap.parts[0]
	sid := db.series.resolve(abTags[0]).ID
	qs := abBase + 500_000*int64(time.Millisecond)
	const runs = 200
	measure := func(name string, f func()) {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		best := 1e18
		for r := 0; r < 5; r++ {
			t0 := monotonicNanos()
			for i := 0; i < runs; i++ {
				f()
			}
			best = min(best, float64(sinceNanos(t0))/runs)
		}
		runtime.ReadMemStats(&after)
		t.Logf("  %-40s %7.1f us, %7d B per call, %4d objects", name, best/1e3,
			(after.TotalAlloc-before.TotalAlloc)/(5*runs), (after.Mallocs-before.Mallocs)/(5*runs))
	}
	t.Logf("one read of a one-second window of a million-row series, best of 5 x %d:", runs)
	var reused readBuf
	measure("part.read, reused read buffer", func() { p.read(sid, qs, qs+int64(time.Second), nil, &reused) })
	measure("part.read, fresh read buffer", func() {
		var b readBuf
		p.read(sid, qs, qs+int64(time.Second), nil, &b)
	})
	measure("db.Query", func() { db.Query(abTags[0], qs, qs+int64(time.Second)) })
	db.release(snap)
}
