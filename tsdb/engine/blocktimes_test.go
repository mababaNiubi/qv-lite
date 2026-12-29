package engine

import (
	"fmt"
	"os"
	"slices"
	"testing"
)

// TestBlockTimes reports how long the worker takes for one hand-off block
// while a writer keeps it busy: the whole block, and the WAL write at its
// end. A query that arrives behind a slow block waits for it, so the tail
// of these times is the tail of the read-your-writes barrier. The times
// are wall-clock, read from the monotonic clock around the block and
// around the write, so they include what the OS did to the thread; the
// cycles in TestWorkerBreakdown do not. The worker records them only
// when a test asks it to. Enable with QV2_AB=1.
func TestBlockTimes(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	t.Logf("%-8s %6s | %-27s | %-27s | %7s | %s", "scenario", "block", "block us: p50 p90 p99 max", "WAL write us: p50 p90 p99 max", "flushes", "points per block, WAL bytes per write")
	for _, sc := range []struct {
		name  string
		tags  int
		block int
	}{{"10000", 10000, 2048}, {"100000", 100000, 2048}, {"100000", 100000, 4096}, {"single", 1, 2048}} {
		pts := abWorkload(sc.tags, 4_000_000, 0, false)
		db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, ingestBlockRows: sc.block, MemtableBytes: 1 << 40})
		if err != nil {
			t.Fatal(err)
		}
		db.ingest.timing = true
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
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
		in := &db.ingest
		in.mu.Lock()
		blocks, writes := slices.Clone(in.blockNs), slices.Clone(in.writeNs)
		writeN, writeBytes := in.writeN, in.writeBytes
		in.mu.Unlock()
		t.Logf("%-8s %6d | %s | %s | %7d | %.0f, %.0f",
			sc.name, sc.block, spread(blocks), spread(writes), db.Stats().Commits,
			float64(4_000_000)/float64(max(len(blocks), 1)), float64(writeBytes)/float64(max(writeN, 1)))
		db.abandon()
	}
}

// spread returns the p50, p90, p99 and max of a list of nanosecond counts,
// in microseconds.
func spread(v []int64) string {
	if len(v) == 0 {
		return "no samples"
	}
	c := slices.Clone(v)
	slices.Sort(c)
	at := func(q float64) int64 { return c[min(int(q*float64(len(c))), len(c)-1)] }
	return fmt.Sprintf("%6.0f %6.0f %6.0f %6.0f", float64(at(0.50))/1e3, float64(at(0.90))/1e3, float64(at(0.99))/1e3, float64(c[len(c)-1])/1e3)
}
