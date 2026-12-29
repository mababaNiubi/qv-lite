package engine

import (
	"math"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/disk"
)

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
	ts := []int64{abBase + 1234567*int64(time.Millisecond)}
	dst := make([]byte, 0, 64)
	mul, v, round := pow10[2], 1234.56, 0.0
	t.Logf("one row, best of 5 runs, ns per call:")
	t.Logf("  time block                          %5.1f", per(func() { dst = disk.AppendTimeBlock(dst[:0], ts, abBase) }))
	t.Logf("  rounding to the table precision     %5.1f", per(func() { round = math.Round(v*mul) / mul }))
	_ = round

	abWorkload(1000, 256, 0, false)
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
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
		got = db.series.resolve(abTags[i&(len(abTags)-1)])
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
