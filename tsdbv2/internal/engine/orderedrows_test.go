package engine

import (
	"math/rand"
	"os"
	"runtime"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
)

// TestOrderedRows checks the merge of a buffer's runs against the stable
// sort it replaced, on buffers built from the same random arrivals as
// TestRunsByArrival, and on a dense buffer with one late row.
func TestOrderedRows(t *testing.T) {
	rng := rand.New(rand.NewSource(13))
	inOrder := func(rows []row) bool {
		for i := 1; i < len(rows); i++ {
			if rows[i-1].TS >= rows[i].TS {
				return false
			}
		}
		return true
	}
	var n, late, wild, same int
	var scratch flushScratch
	for iter := 0; iter < 20000; iter++ {
		a := arrivals(rng, rng.Intn(300), iter%5 == 0)
		m := newMemtable()
		s := newSeries(1, "")
		for _, p := range a {
			m.append(s, p.TS, float64(m.Rows))
		}
		rows, runs, unordered, dup, _ := m.Lookup(1, false)
		if len(rows) == 0 {
			continue
		}
		n++
		if unordered {
			late++
			if len(runs) == 0 {
				wild++
			}
		}
		if dup {
			same++
		}
		want := sortedRows(nil, rows)
		got := scratch.orderedRows(rows, runs, unordered)
		if !slices.Equal(got, want) {
			t.Fatalf("runs %v, out of order %v, duplicate %v: got %+v, want %+v\nrows %+v", runs, unordered, dup, got, want, rows)
		}
		if !inOrder(got) {
			t.Fatalf("the result has equal or falling timestamps: %+v", got)
		}
	}

	// A dense series of two million timestamps with one row that arrived
	// late, at each of a few places: it repeats a timestamp from the first
	// half of the rows, and it is the newest with that timestamp.
	const n2 = 1 << 21
	for _, at := range []int{4, 1000, 1 << 20, n2 - 1} {
		rows := make([]row, 0, n2+1)
		for i := 0; i < n2; i++ {
			if i == at {
				rows = append(rows, floatRow(int64(at)/2, -1))
			}
			rows = append(rows, floatRow(int64(i), float64(i)))
		}
		want := sortedRows(nil, rows)
		got := scratch.orderedRows(rows, []int32{int32(at)}, true)
		at2 := at / 2
		if !slices.Equal(got, want) || len(got) != n2 || got[at2].Float64() != -1 || got[at2].TS != int64(at2) {
			t.Fatalf("late row at %d: %d rows (want %d), equal to the sort: %v, row %d is %+v", at, len(got), n2, slices.Equal(got, want), at2, got[at2])
		}
	}
	t.Logf("%d buffers: %d with a late row (%d with too many runs to track), %d with a repeated timestamp", n, late, wild, same)
}

func TestFlushSortBufferLimit(t *testing.T) {
	var scratch flushScratch
	small := []row{{TS: 2}, {TS: 1}}
	cached := scratch.orderedRows(small, []int32{1}, true)
	large := make([]row, maxFlushSortRows+1)
	got := scratch.orderedRows(large, nil, false)
	if len(got) != 1 || cap(scratch.ordered) != cap(cached) {
		t.Fatal("oversized flush changed the cached sort buffer")
	}
	got = scratch.orderedRows(small, nil, true) // stable-sort fallback
	if &got[0] != &cached[0] || got[0].TS != 1 || small[0].TS != 2 {
		t.Fatal("fallback did not use the cached copy")
	}
}

// TestOrderedRowsCost times the merge and the stable sort on a dense buffer
// of two million rows, by number of runs and by how the runs overlap. The
// two are timed alternately on the calling thread, in thread cycles.
// Enable with QV2_AB=1.
func TestOrderedRowsCost(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	threadCyclesPerSecond()
	const n = 1 << 21
	// build makes n rows in k runs of equal length that each rise. In the
	// first shape every run lies before the one before it, as after a
	// writer wrapped around; in the second a run overlaps half of the one
	// before it; in the third the runs are interleaved, so that all their
	// heads are equal contenders at every row. With dup set every third
	// row repeats its predecessor's timestamp.
	build := func(k, shape int, dup bool) ([]row, []int32) {
		rows := make([]row, 0, n)
		per := n / k
		var runs []int32
		for r := 0; r < k; r++ {
			for i := 0; i < per; i++ {
				var ts int64
				switch shape {
				case 0:
					ts = int64((k-1-r)*per + i)
				case 1:
					ts = int64(r*per/2 + i)
				default:
					ts = int64(i*k + r)
				}
				v := float64(r*per + i)
				if dup && i%3 == 2 {
					rows = append(rows, floatRow(rows[len(rows)-1].TS, v))
					continue
				}
				rows = append(rows, floatRow(ts, v))
			}
			if r+1 < k {
				runs = append(runs, int32(len(rows)))
			}
		}
		return rows, runs
	}
	timeRun := func(f func() []row) float64 {
		c0 := threadCycles()
		f()
		return cyclesToNanos(threadCycles()-c0) / 1e6
	}
	for shape, name := range []string{"disjoint", "half overlap", "interleaved"} {
		for _, k := range []int{1, 2, 4, 8, 16, 32, 64} {
			for _, dup := range []bool{false, true} {
				if dup && k > 2 {
					continue
				}
				rows, runs := build(k, shape, dup)
				stable := func() []row { return sortedRows(nil, rows) }
				merge := func() []row {
					var cur, end [memtable.MaxRuns + 1]int
					return mergeRuns(make([]row, 0, len(rows)), rows, runs, cur[:k], end[:k])
				}
				if got, want := merge(), stable(); !slices.Equal(got, want) {
					t.Fatalf("%s, %d runs, duplicates %v: the merge differs from the sort", name, k, dup)
				}
				var sortMs, mergeMs [5]float64
				for i := range sortMs {
					if i%2 == 0 {
						sortMs[i], mergeMs[i] = timeRun(stable), timeRun(merge)
					} else {
						mergeMs[i], sortMs[i] = timeRun(merge), timeRun(stable)
					}
				}
				slices.Sort(sortMs[:])
				slices.Sort(mergeMs[:])
				t.Logf("%-13s, %2d runs, duplicates %v: stable sort %6.1f ms, merge %6.1f ms", name, k, dup, sortMs[2], mergeMs[2])
			}
		}
	}
}
