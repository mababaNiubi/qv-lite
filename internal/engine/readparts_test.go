package engine

import (
	"os"
	"slices"
	"testing"
	"time"
)

// TestReadParts splits the latency of one query into its steps, for a
// dense single series: the read-your-writes barrier, the tag lookup, the
// snapshot, the active memtable, each sealed memtable, and the parts. A
// query for one second in the middle of a million rows of one series
// should touch one or two row groups of one part; the numbers say where
// the time goes instead. Enable with QV2_AB=1.
func TestReadParts(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	type scenario struct {
		name string
		tags int
		load bool // a writer running flat out behind the queries
	}
	for _, sc := range []scenario{{"single, idle", 1, false}, {"single, writer", 1, true}, {"10000, idle", 10000, false}} {
		pts := abWorkload(sc.tags, 8_000_000, 0, false)
		db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, ingestBlockRows: 2048})
		if err != nil {
			t.Fatal(err)
		}
		batch := make([]Point, 0, 256)
		write := func(p []abPoint) {
			batch = batch[:0]
			for _, x := range p {
				batch = append(batch, Point{Tag: abTags[x.tagIdx], Timestamp: x.TS, Value: x.val})
			}
			if err := db.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		for start := 0; start+256 <= 1_000_000; start += 256 {
			write(pts[start : start+256])
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		qs := abBase + int64(500_000)*int64(time.Millisecond)
		s := db.series.resolve(abTags[0])
		stop := make(chan struct{})
		done := make(chan struct{})
		if sc.load {
			go func() {
				defer close(done)
				for {
					select {
					case <-stop:
						return
					default:
					}
					write(pts[2_000_000 : 2_000_000+256])
				}
			}()
		} else {
			close(done)
		}
		rb := &readBuf{}
		const queries = 400
		type step struct{ name string }
		steps := []step{{"barrier"}, {"snapshot"}, {"active memtable"}, {"sealed memtables"}, {"parts"}, {"merge"}}
		var totals [6][]time.Duration
		var all []time.Duration
		for i := 0; i < queries; i++ {
			if i%4 == 0 {
				time.Sleep(2 * time.Millisecond)
			}
			marks := [7]int64{}
			marks[0] = monotonicNanos()
			if err := db.waitIngest(); err != nil {
				t.Fatal(err)
			}
			marks[1] = monotonicNanos()
			snap := db.acquire()
			marks[2] = monotonicNanos()
			rows, runs, unordered, dup, _ := snap.active.Lookup(s.ID, true)
			_ = rows
			marks[3] = monotonicNanos()
			nSealed := 0
			for _, m := range snap.sealed {
				r, _, _, _, ok := m.Lookup(s.ID, false)
				if ok {
					nSealed++
				}
				_ = r
			}
			marks[4] = monotonicNanos()
			var samples []Sample
			for _, p := range snap.parts {
				samples, _ = p.read(s.ID, qs, qs+int64(time.Second), samples, rb)
			}
			marks[5] = monotonicNanos()
			samples = appendRows(samples, rows, runs, qs, qs+int64(time.Second), unordered, dup)
			marks[6] = monotonicNanos()
			db.release(snap)
			for k := range steps {
				totals[k] = append(totals[k], time.Duration(marks[k+1]-marks[k]))
			}
			all = append(all, time.Duration(marks[6]-marks[0]))
			if i == 0 {
				t.Logf("%s: %d parts, %d rows read from them, %d sealed memtables, %d rows in the active one", sc.name, len(snap.parts), len(samples), nSealed, len(rows))
			}
		}
		close(stop)
		<-done
		p := func(v []time.Duration, q float64) float64 {
			c := slices.Clone(v)
			slices.Sort(c)
			return float64(c[min(int(q*float64(len(c))), len(c)-1)]) / 1e6
		}
		t.Logf("%-15s | total p50 %6.3f p99 %6.3f ms |", sc.name, p(all, 0.5), p(all, 0.99))
		for k, st := range steps {
			t.Logf("    %-18s p50 %6.3f  p99 %6.3f ms", st.name, p(totals[k], 0.5), p(totals[k], 0.99))
		}
		db.abandon()
	}
}
