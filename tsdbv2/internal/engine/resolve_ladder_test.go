package engine

import (
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
)

// TestResolveLadder prices the tag lookup on the calling thread as a ladder,
// for several series counts: the loop alone, then the hash, then the probe
// slot, then the series struct with the name compare, then the same lookup
// done in two passes so that the misses of several points overlap. At 100k
// series the lookup is three dependent cache misses per point, and that is
// where the calling thread spends its time. The number is the calling
// thread's own CPU time per point over a long run (the OS books it in
// 15.625 ms steps), the fastest of several interleaved runs. Enable with
// QV2_AB=1.
func TestResolveLadder(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	const passes, runs = 32, 5
	for _, tags := range []int{1000, 10000, 100000} {
		pts := abWorkload(tags, 256*384, 0, false)
		db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
		if err != nil {
			t.Fatal(err)
		}
		b := make([]Point, 0, 256)
		for _, tag := range abTags {
			b = append(b, Point{Tag: tag, Timestamp: abBase, Value: 1})
			if len(b) == 256 {
				if err := db.WriteBatch(b); err != nil {
					t.Fatal(err)
				}
				b = b[:0]
			}
		}
		if len(b) > 0 {
			if err := db.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
		cat := db.series
		tab := cat.cache.Load()
		sink := uint64(0)
		type rung struct {
			name string
			f    func(pts []abPoint)
		}
		rungs := []rung{
			{"loop only", func(pts []abPoint) {
				for i := range pts {
					sink += uint64(pts[i].TS)
				}
			}},
			{"+ hash of the tag", func(pts []abPoint) {
				for i := range pts {
					sink += hashTag(abTags[pts[i].tagIdx])
				}
			}},
			{"+ probe slot", func(pts []abPoint) {
				for i := range pts {
					h := hashTag(abTags[pts[i].tagIdx])
					if tab.slot[h&tab.mask].Load() != nil {
						sink++
					}
				}
			}},
			{"+ series struct and name compare (resolve)", func(pts []abPoint) {
				for i := range pts {
					if cat.resolve(abTags[pts[i].tagIdx]) != nil {
						sink++
					}
				}
			}},
		}
		for _, depth := range []int{8, 16, 32, 64, 256} {
			rungs = append(rungs, rung{"two passes, " + strconv.Itoa(depth) + " points ahead", twoPassLookup(tab, depth, &sink)})
		}
		samples := make([][]float64, len(rungs))
		for r := 0; r < runs; r++ {
			for i, g := range rungs {
				c0 := threadTimes()
				for k := 0; k < passes; k++ {
					g.f(pts)
				}
				c1 := threadTimes()
				samples[i] = append(samples[i], float64(c1.user-c0.user+c1.kernel-c0.kernel)/float64(passes*len(pts)))
			}
		}
		t.Logf("%d tags; calling thread CPU, fastest of %d interleaved runs of %d points, ns per point:", tags, runs, passes*len(pts))
		for i, g := range rungs {
			t.Logf("  %-46s %6.1f", g.name, slices.Min(samples[i]))
		}
		db.abandon()
	}
}

// twoPassLookup resolves every point's tag the way a batch could: one pass
// hashes the tags of the next depth points and loads their slots and series
// structs, which are independent of each other, then a second pass compares
// the names. The two buffers alternate, so the loads of the next group are
// in flight while the previous one is used.
func twoPassLookup(tab *seriesCache, depth int, sink *uint64) func(pts []abPoint) {
	type group struct {
		h    []uint64
		s    []*series
		name []string
	}
	a := group{make([]uint64, depth), make([]*series, depth), make([]string, depth)}
	b := group{make([]uint64, depth), make([]*series, depth), make([]string, depth)}
	load := func(g *group, tag string, i int) {
		g.h[i] = hashTag(tag)
		g.s[i] = tab.slot[g.h[i]&tab.mask].Load()
		if g.s[i] != nil {
			g.name[i] = g.s[i].Tag
		}
	}
	return func(pts []abPoint) {
		if len(pts) < depth {
			return
		}
		for i := 0; i < depth; i++ {
			load(&a, abTags[pts[i].tagIdx], i)
		}
		cur, next := &a, &b
		for start := 0; start < len(pts); start += depth {
			if stop := min(start+2*depth, len(pts)); start+depth < stop {
				for i := start + depth; i < stop; i++ {
					load(next, abTags[pts[i].tagIdx], i-start-depth)
				}
			}
			stop := min(start+depth, len(pts))
			for i := start; i < stop; i++ {
				if cur.s[i-start] != nil && cur.name[i-start] == abTags[pts[i].tagIdx] {
					*sink++
				}
			}
			cur, next = next, cur
		}
	}
}
