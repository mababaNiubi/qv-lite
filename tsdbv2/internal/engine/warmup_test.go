package engine

import (
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"
)

// TestCatalogWarmup separates what the two threads spend per point while
// the series are being created from what they spend once every series
// exists. A benchmark that opens a fresh database and writes a million
// points over 100k tags makes a tenth of its points create a series; a
// deployment pays that once. It also runs the tags in two arrival orders:
// the workload's round robin, in which series ids follow arrival order, and
// a shuffled fixed order, which is what an arbitrary collector produces.
//
// The costs are read as thread cycles, which are not booked in 15.625 ms
// steps, and converted at the calibrated rate; the CPU time from the OS is
// printed next to them for the steady state as a cross-check. Each
// configuration is run several times, interleaved with the others, and the
// fastest run is kept: background load only ever adds time. Enable with
// QV2_AB=1.
func TestCatalogWarmup(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	if threadCycles() == 0 {
		t.Skip("thread cycles cannot be read here")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	t.Logf("thread cycles per second while busy: %.3f GHz; %d points per pass, batch 256; ns per point",
		threadCyclesPerSecond()/1e9, 256*384)
	type config struct {
		order string
		tags  int
	}
	configs := []config{{"round robin", 1000}, {"round robin", 10000}, {"round robin", 100000}, {"shuffled", 1000}, {"shuffled", 10000}, {"shuffled", 100000}}
	const passes, rounds = 24, 3
	results := make([][]warmupResult, len(configs))
	for round := 0; round < rounds; round++ {
		for i, cfg := range configs {
			results[i] = append(results[i], warmupRun(t, cfg.order, cfg.tags, passes))
		}
	}
	for i, cfg := range configs {
		best := func(f func(warmupResult) float64) float64 {
			m := 1e18
			for _, r := range results[i] {
				m = min(m, f(r))
			}
			return m
		}
		t.Logf("%-11s %6d tags | first pass, series created: caller %7.1f, worker %7.1f, wall %7.1f | later passes: caller %6.1f (median %6.1f), worker %6.1f (median %6.1f), wall %6.1f | OS CPU time: caller %6.1f, worker %6.1f",
			cfg.order, cfg.tags,
			best(func(r warmupResult) float64 { return r.firstC }), best(func(r warmupResult) float64 { return r.firstW }), best(func(r warmupResult) float64 { return r.firstWall }),
			best(func(r warmupResult) float64 { return r.c }), best(func(r warmupResult) float64 { return r.cMed }),
			best(func(r warmupResult) float64 { return r.w }), best(func(r warmupResult) float64 { return r.wMed }), best(func(r warmupResult) float64 { return r.wall }),
			best(func(r warmupResult) float64 { return r.cpuC }), best(func(r warmupResult) float64 { return r.cpuW }))
	}
}

// warmupResult is what one warmupRun measured, in ns per point.
type warmupResult struct {
	firstC, firstW, firstWall float64 // the pass that creates the series
	c, w, wall                float64 // the fastest later pass, per thread
	cMed, wMed                float64 // the median later pass
	cpuC, cpuW                float64 // OS CPU time over all later passes
}

func warmupRun(t *testing.T, order string, tags, passes int) (res warmupResult) {
	t.Helper()
	pts := abWorkload(tags, 256*384, 0, false)
	if order == "shuffled" {
		perm := make([]int, tags)
		for i := range perm {
			perm[i] = i
		}
		rand.New(rand.NewPCG(7, 11)).Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		for i := range pts {
			pts[i].tagIdx = perm[pts[i].tagIdx]
		}
	}
	db, err := openProfiled(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, MemtableBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer db.abandon()
	batch := make([]Point, 0, 256)
	step := int64(len(pts)) * int64(time.Millisecond)
	pass := func(k int) (callerC, workerC, wall float64) {
		off := int64(k) * step
		c0, w0, t0 := threadCycles(), db.ingest.profile.cpuCycles.Load(), monotonicNanos()
		for start := 0; start < len(pts); start += 256 {
			batch = batch[:0]
			for _, p := range pts[start:min(start+256, len(pts))] {
				batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.TS + off, Value: p.val})
			}
			if err := db.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
		per := 1 / float64(len(pts))
		return cyclesToNanos(threadCycles()-c0) * per, cyclesToNanos(db.ingest.profile.cpuCycles.Load()-w0) * per, float64(sinceNanos(t0)) * per
	}
	res.firstC, res.firstW, res.firstWall = pass(0)
	cpuC0, cpuW0, n := threadCPUNanos(), db.ingest.profile.cpuNanos.Load(), 0
	var cs, ws, walls []float64
	for k := 1; k < passes; k++ {
		c, w, wall := pass(k)
		cs, ws, walls = append(cs, c), append(ws, w), append(walls, wall)
		n += len(pts)
	}
	slices.Sort(cs)
	slices.Sort(ws)
	slices.Sort(walls)
	res.c, res.cMed, res.w, res.wMed, res.wall = cs[0], cs[len(cs)/2], ws[0], ws[len(ws)/2], walls[0]
	per := 1 / float64(n)
	res.cpuC = float64(threadCPUNanos()-cpuC0) * per
	res.cpuW = float64(db.ingest.profile.cpuNanos.Load()-cpuW0) * per
	return res
}
