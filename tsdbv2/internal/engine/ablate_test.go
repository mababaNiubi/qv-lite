package engine

import (
	"math"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

const ablateNone = ablateFrame | ablateWrite | ablatePublish

// TestAblateStages prices the stages of the worker's path as a ladder: each
// rung switches one more stage on, so the difference between neighbouring
// rungs is that stage's cost with the earlier ones present. Taking stages
// out one at a time does not add up, because leaving out any one of them
// also removes its effect on the hot loop. The number is the worker's own
// CPU time per point, read from the OS. Each rung is run several times,
// interleaved, and the fastest run counts: background load only ever adds
// time. Enable with QV2_AB=1.
func TestAblateStages(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	const passes, runs = 32, 5 // long runs: the OS books thread CPU time in 15.625 ms steps
	type rung struct {
		name string
		skip int
	}
	orders := []struct {
		name  string
		rungs []rung
	}{
		{"frame, publish, WAL write", []rung{
			{"nothing", ablateNone},
			{"frame", ablateNone &^ ablateFrame},
			{"frame + publish", ablateNone &^ (ablateFrame | ablatePublish)},
			{"all stages", 0},
		}},
		{"WAL write, publish, frame", []rung{
			{"nothing", ablateNone},
			{"write", ablateNone &^ ablateWrite},
			{"write + publish", ablateNone &^ (ablateWrite | ablatePublish)},
			{"all stages", 0},
		}},
	}
	for _, tags := range []int{1000, 100000} {
		pts := abWorkload(tags, 256*384, 0, false)
		for _, o := range orders {
			samples := make([][]float64, len(o.rungs))
			for r := 0; r < runs; r++ {
				for i, g := range o.rungs {
					worker, _ := ablateRun(t, tags, g.skip, 0, pts, passes)
					samples[i] = append(samples[i], worker)
				}
			}
			t.Logf("%d tags, batch 256, worker CPU, adding in this order: %s. Fastest of %d interleaved runs of %d points, ns per point:", tags, o.name, runs, len(pts)*passes)
			prev := 0.0
			for i, g := range o.rungs {
				best := slices.Min(samples[i])
				if i == 0 {
					t.Logf("  %-22s %6.1f", g.name, best)
				} else {
					t.Logf("  %-22s %6.1f   this stage adds %6.1f", g.name, best, best-prev)
				}
				prev = best
			}
		}
	}
}

// TestBlockSizeCost reports what a point costs on the worker and on the
// calling thread for several hand-off block sizes. One block is one WAL
// write, so the block size is the trade-off between writing less often and
// a query waiting longer for its own writes. Enable with QV2_AB=1.
func TestBlockSizeCost(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	const passes, runs = 24, 5
	pts := abWorkload(1000, 256*384, 0, false)
	blocks := []int{256, 512, 1024, 2048, 4096, 16384, 65536}
	workers, callers := make([][]float64, len(blocks)), make([][]float64, len(blocks))
	for r := 0; r < runs; r++ {
		for i, block := range blocks {
			worker, caller := ablateRun(t, 1000, 0, block, pts, passes)
			workers[i], callers[i] = append(workers[i], worker), append(callers[i], caller)
		}
	}
	t.Logf("1000 tags, batch 256; fastest of %d interleaved runs of %d points; CPU ns per point", runs, len(pts)*passes)
	t.Logf("  %-11s %10s %12s", "block", "worker", "caller thread")
	for i, block := range blocks {
		t.Logf("  %-11d %10.1f %12.1f", block, slices.Min(workers[i]), slices.Min(callers[i]))
	}
}

// ablateRun writes the workload with the given stages left out and returns
// what the worker and the calling thread spent per point, in nanoseconds
// of CPU time read from the OS. The memtable never fills.
func ablateRun(t *testing.T, tags, skip, block int, pts []abPoint, passes int) (worker, caller float64) {
	t.Helper()
	db, err := openProfiled(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, MemtableBytes: 1 << 30, IngestBlock: block})
	if err != nil {
		t.Fatal(err)
	}
	defer db.abandon()
	db.ablate = skip
	batch := make([]Point, 0, 256)
	step := int64(len(pts)) * int64(time.Millisecond)
	n := 0
	c0 := threadTimes()
	for k := 0; k < passes; k++ {
		off := int64(k) * step
		for start := 0; start < len(pts); start += 256 {
			batch = batch[:0]
			for _, p := range pts[start:min(start+256, len(pts))] {
				batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.TS + off, Value: p.val})
			}
			if err := db.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			n += len(batch)
		}
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	c1 := threadTimes()
	return float64(db.ingest.profile.cpuNanos.Load()) / float64(n), float64(c1.user-c0.user+c1.kernel-c0.kernel) / float64(n)
}

// TestWritePathParts times the pieces of a point's journey one by one in
// tight loops: the tag lookup, the buffer append, the two blocks of a
// one-row run, the decimal scale search and the rounding. Enable with
// QV2_AB=1.
func TestWritePathParts(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	const n = 300000
	per := func(f func()) float64 {
		for i := 0; i < n/10; i++ {
			f()
		}
		best := 1e18
		for r := 0; r < 5; r++ {
			t0 := monotonicNanos()
			for i := 0; i < n; i++ {
				f()
			}
			best = min(best, float64(sinceNanos(t0))/n)
		}
		return best
	}
	one := []float64{1234.56}
	ts := []int64{abBase + 1234567*int64(time.Millisecond)}
	dst := make([]byte, 0, 64)
	mul, v, round := pow10[2], 1234.56, 0.0
	t.Logf("one row, best of 5 runs, ns per call:")
	t.Logf("  time block                          %5.1f", per(func() { dst = disk.AppendTimeBlock(dst[:0], ts, abBase) }))
	t.Logf("  value block, two decimals           %5.1f", per(func() { dst = appendFloatBlock(dst[:0], one) }))
	t.Logf("  decimal scale search alone          %5.1f", per(func() { decimalScale(one) }))
	t.Logf("  rounding to the table precision     %5.1f", per(func() { round = math.Round(v*mul) / mul }))
	_ = round

	abWorkload(1000, 256, 0, false)
	db, err := Open(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := make([]Point, 0, len(abTags))
	for _, tag := range abTags {
		b = append(b, Point{Tag: tag, Timestamp: abBase, Value: 1})
	}
	if err := db.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	m := db.write.active
	i := 0
	var got *series
	t.Logf("  tag -> series, %d tags in the cache   %5.1f", len(abTags), per(func() {
		i++
		got = db.cat.resolve(abTags[i&(len(abTags)-1)])
	}))
	m.BeginBlock()
	t.Logf("  buffer lookup and row staging      %5.1f", per(func() {
		i++
		m.Append(&got.Series, floatRow(int64(i), v), false)
	}))
}

// TestWriteSyscallCost times one write of a buffered file for several
// sizes. The WAL's write amortisation depends on it, and on this machine,
// with real-time protection on, a write costs far more than the copy.
// Enable with QV2_AB=1.
func TestWriteSyscallCost(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	t.Logf("one write to a buffered file, microseconds: size | median | min | max | ns per byte at the median")
	for _, size := range []int{4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20} {
		f, err := os.CreateTemp(t.TempDir(), "w")
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, size)
		for i := 0; i < 4; i++ {
			if _, err := f.Write(buf); err != nil {
				t.Fatal(err)
			}
		}
		var durs []float64
		for i := 0; i < 40; i++ {
			t0 := monotonicNanos()
			if _, err := f.Write(buf); err != nil {
				t.Fatal(err)
			}
			durs = append(durs, float64(sinceNanos(t0))/1e3)
		}
		f.Close()
		slices.Sort(durs)
		med := durs[len(durs)/2]
		t.Logf("  %5d KiB | %7.1f | %7.1f | %8.1f | %.2f", size>>10, med, durs[0], durs[len(durs)-1], med*1e3/float64(size))
	}
}
