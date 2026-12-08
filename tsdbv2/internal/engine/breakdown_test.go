package engine

import (
	"os"
	"runtime"
	"testing"
	"time"
)

// TestWorkerBreakdown says where the worker's cycles go in the saturated
// pipeline: the per-point loop inside the blocks, the drain at the end of a
// block (the WAL write and the publish), the rest of the block, and what
// the worker does around the blocks. The calling thread's cycles and the
// wall are printed next to them. Everything is per point, read as thread
// cycles, the fastest pass of several interleaved runs. Enable with
// QV2_AB=1.
func TestWorkerBreakdown(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	if threadCycles() == 0 {
		t.Skip("thread cycles cannot be read here")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	t.Logf("thread cycles per second while busy: %.3f GHz", threadCyclesPerSecond()/1e9)
	const passes, rounds = 24, 3
	for _, tags := range []int{1000, 10000, 100000} {
		pts := abWorkload(tags, 256*384, 0, false)
		best := breakdownRun{}
		for round := 0; round < rounds; round++ {
			best = best.min(breakdownRunOnce(t, pts, passes))
		}
		t.Logf("%6d tags | caller %6.1f | worker %6.1f: loop %6.1f, drain %6.1f, rest of block %6.1f | around blocks %5.1f | wall %6.1f",
			tags, best.caller, best.total, best.loop, best.drain, best.total-best.loop-best.drain, best.wrap, best.wall)
	}
}

type breakdownRun struct {
	caller, total, loop, drain, wrap, wall float64
}

func (a breakdownRun) min(b breakdownRun) breakdownRun {
	if b.total == 0 {
		return a
	}
	if a.total == 0 {
		return b
	}
	return breakdownRun{min(a.caller, b.caller), min(a.total, b.total), min(a.loop, b.loop), min(a.drain, b.drain), min(a.wrap, b.wrap), min(a.wall, b.wall)}
}

func breakdownRunOnce(t *testing.T, pts []abPoint, passes int) (res breakdownRun) {
	t.Helper()
	db, err := openProfiled(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, MemtableBytes: 1 << 40})
	if err != nil {
		t.Fatal(err)
	}
	defer db.abandon()
	batch := make([]Point, 0, 256)
	step := int64(len(pts)) * int64(time.Millisecond)
	pass := func(k int) breakdownRun {
		off := int64(k) * step
		in := db.ingest.profile
		c0, t0 := threadCycles(), monotonicNanos()
		w0, l0, d0, r0 := in.cpuCycles.Load(), in.loopCycles.Load(), in.drainCycles.Load(), in.wrapCycles.Load()
		for start := 0; start < len(pts); start += 256 {
			batch = batch[:0]
			for _, p := range pts[start:min(start+256, len(pts))] {
				batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.ts + off, Value: p.val})
			}
			if err := db.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
		per := 1 / float64(len(pts))
		c := func(d uint64) float64 { return cyclesToNanos(d) * per }
		return breakdownRun{
			caller: cyclesToNanos(threadCycles()-c0) * per,
			total:  c(in.cpuCycles.Load() - w0),
			loop:   c(in.loopCycles.Load() - l0),
			drain:  c(in.drainCycles.Load() - d0),
			wrap:   c(in.wrapCycles.Load() - r0),
			wall:   float64(sinceNanos(t0)) * per,
		}
	}
	pass(0) // creates the series
	for k := 1; k < passes; k++ {
		res = res.min(pass(k))
	}
	return res
}
