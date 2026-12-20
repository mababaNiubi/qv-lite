package engine

import (
	"math/rand"
	"runtime"
	"slices"
	"testing"
	"time"
)

// Run outside the full-day timer. Reopen with each cache setting and use
// the same windows so directory and frame-layout changes stay comparable.
func checkE2EWindows(b *testing.B, dir string, base int64) {
	b.Helper()
	runtime.GC()
	const warm, count = 32, 2048
	for _, cache := range []int{0, -1} {
		db, err := openTestTable(dir, Options{FloatPrecision: 2, Sync: SyncBuffered, FrameCacheBytes: cache})
		if err != nil {
			b.Fatal(err)
		}
		rng := rand.New(rand.NewSource(20261206))
		var latency [count]time.Duration
		over := 0
		for i := range warm + count {
			k := rng.Intn(e2eDayPoints - 4)
			start := base + int64(k)*int64(time.Millisecond)
			begin := monotonicNanos()
			rows, err := db.Query("CPU", start, start+3*int64(time.Millisecond))
			elapsed := sinceNanos(begin)
			if err != nil || len(rows) != 4 {
				_ = db.Close()
				b.Fatalf("window %d returned %d rows, %v", k, len(rows), err)
			}
			for j, r := range rows {
				if r != (Sample{start + int64(j)*int64(time.Millisecond), float64(12300+k+j) / 100}) {
					_ = db.Close()
					b.Fatalf("window %d offset %d: %+v", k, j, r)
				}
			}
			if i >= warm {
				latency[i-warm] = elapsed
				if elapsed > 5*time.Millisecond {
					over++
				}
			}
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
		slices.Sort(latency[:])
		b.Logf("four-point cache=%d n=%d p50=%v p99=%v max=%v over5ms=%d", cache, count,
			latency[count/2], latency[(99*count+99)/100-1], latency[count-1], over)
	}
}
