package engine

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

// TestSingleTagStall reproduces the single-series scenario of the layout
// comparison (TestABQueryLayouts: a million rows in a part, then a writer
// cycling through eight million more, wrapping to the start) and says
// what makes a query slow. Each query is split into the read-your-writes
// barrier and the read, each with its time on the processor; the slowest
// are lined up against what the flush pipeline was doing at the time: the
// worker waiting for room in the queue of sealed memtables, or a commit
// running. The maximum is reported next to the p99, because at a few
// hundred queries the p99 is the third or fourth slowest one. Enable
// with QV2_AB=1.
func TestSingleTagStall(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	threadCyclesPerSecond()
	const points, batch = 1_000_000, 256
	pts := abWorkload(1, points, 0, false)
	more := abWorkload(1, 8_000_000, points, false)
	const load = 3 * time.Second
	for _, block := range []int{2048, 512} {
		dir := t.TempDir()
		open := func() *Table {
			db, err := openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2, ingestBlockRows: block})
			if err != nil {
				t.Fatal(err)
			}
			return db
		}
		toPoints := func(p []abPoint, dst []Point) []Point {
			dst = dst[:0]
			for _, x := range p {
				dst = append(dst, Point{Tag: abTags[x.tagIdx], Timestamp: x.TS, Value: x.val})
			}
			return dst
		}
		db := open()
		buf := make([]Point, 0, batch)
		for start := 0; start < len(pts); start += batch {
			if err := db.WriteBatch(toPoints(pts[start:min(start+batch, len(pts))], buf)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = open()
		qs := abBase + int64(points/2)*int64(time.Millisecond)
		sid := db.series.resolve(abTags[0]).ID
		var narrow []time.Duration
		for i := 0; i < 21; i++ {
			t0 := monotonicNanos()
			if _, err := db.Query(abTags[0], qs, qs+int64(time.Second)); err != nil {
				t.Fatal(err)
			}
			narrow = append(narrow, sinceNanos(t0))
		}

		// The commit's steps, from the hook the crash tests use.
		var hmu sync.Mutex
		var steps [][]int64
		db.CommitHook = func(s CommitStep) error {
			now := monotonicNanos()
			hmu.Lock()
			if s == StepSealed {
				steps = append(steps, make([]int64, 8))
			}
			if len(steps) > 0 && steps[len(steps)-1][s] == 0 {
				steps[len(steps)-1][s] = now
			}
			hmu.Unlock()
			return nil
		}

		// A read's time on the processor, read from the calling thread's
		// cycle count: a slow read whose cycles are few was not running,
		// whichever side took the thread away.
		//
		// A query also notes what the memtables hold for the series: how
		// many rows, whether one of them has a late row, and how many runs
		// the rows of a buffer form.
		type query struct {
			at, wait, read, cpu int64
			held, runs          int64
			late                bool
		}
		var queries []query
		type writes struct {
			n, slow             int
			busy, slowBusy, max int64
		}
		var wr writes
		stop, done := make(chan struct{}), make(chan struct{})
		var mem0 runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&mem0)
		t0 := monotonicNanos()
		go func() {
			defer close(done)
			for start := 0; ; start += batch {
				select {
				case <-stop:
					return
				default:
				}
				if start >= len(more) {
					start = 0
				}
				w0 := monotonicNanos()
				if err := db.WriteBatch(toPoints(more[start:min(start+batch, len(more))], buf)); err != nil {
					return
				}
				d := monotonicNanos() - w0
				wr.n++
				wr.busy += d
				wr.max = max(wr.max, d)
				if d > int64(time.Millisecond) {
					wr.slow++
					wr.slowBusy += d
				}
			}
		}()
		deadline := time.Now().Add(load)
		for time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
			at := monotonicNanos()
			if err := db.waitIngest(); err != nil {
				t.Fatal(err)
			}
			w := monotonicNanos()
			c0 := threadCycles()
			// What Query does after its wait. Going through Query would
			// wait once more, for the batches the writer handed over in
			// between, and that wait is not the read.
			snap := db.acquire()
			var q query
			hold := func(rows []row, runs []int32, unordered, _ bool) {
				q.held += int64(len(rows))
				q.runs = max(q.runs, int64(len(runs)))
				q.late = q.late || unordered
			}
			r, runs, u, d, _ := snap.active.Lookup(sid, true)
			hold(r, runs, u, d)
			for _, m := range snap.sealed {
				r, runs, u, d, _ = m.Lookup(sid, false)
				hold(r, runs, u, d)
			}
			rows, err := db.query(snap, sid, qs, qs+int64(time.Second))
			db.release(snap)
			if err != nil || len(rows) != 1001 {
				t.Fatalf("query: %d rows, %v", len(rows), err)
			}
			now, c1 := monotonicNanos(), threadCycles()
			q.at, q.wait, q.read, q.cpu = at-t0, w-at, now-w, int64(cyclesToNanos(c1-c0))
			queries = append(queries, q)
		}
		close(stop)
		<-done
		elapsed := monotonicNanos() - t0
		var mem1 runtime.MemStats
		runtime.ReadMemStats(&mem1)

		in := &db.flush.timing
		in.mu.Lock()
		sealCalls := in.sealCalls
		sealWait, queueWait, commit, sort := in.sealWait, in.queueWait, in.commit, in.sort
		waits, commits := in.waits.spans(), in.commits.spans()
		in.mu.Unlock()
		hmu.Lock()
		hsteps := make([][]int64, len(steps))
		for i := range steps {
			hsteps[i] = slices.Clone(steps[i])
		}
		hmu.Unlock()

		ms := func(d int64) float64 { return float64(d) / 1e6 }
		pct := func(v []int64, q float64) float64 {
			if len(v) == 0 {
				return 0
			}
			c := slices.Clone(v)
			slices.Sort(c)
			return ms(c[min(int(q*float64(len(c))), len(c)-1)])
		}
		slices.Sort(narrow)
		waitsAt, readsAt, totals, cpuAt := make([]int64, len(queries)), make([]int64, len(queries)), make([]int64, len(queries)), make([]int64, len(queries))
		for i, q := range queries {
			waitsAt[i], readsAt[i], totals[i], cpuAt[i] = q.wait, q.read, q.wait+q.read, q.cpu
		}
		over := func(v []int64, limit int64) int {
			n := 0
			for _, x := range v {
				if x > limit {
					n++
				}
			}
			return n
		}
		t.Logf("single tag, block %d: narrow read after reopen %.3f ms; %d queries in %.1f s", block, float64(narrow[len(narrow)/2])/1e6, len(queries), ms(elapsed)/1e3)
		t.Logf("  writer: %.1f M points/s; blocked over 1 ms in %d of %d batches, %.0f ms in all, longest %.1f ms",
			float64(wr.n)*batch/float64(elapsed)*1e3, wr.slow, wr.n, ms(wr.slowBusy), ms(wr.max))
		t.Logf("  barrier: p50 %.2f  p90 %.2f  p99 %.2f  max %.2f ms; over 2 ms: %d, over 5 ms: %d, over 20 ms: %d",
			pct(waitsAt, 0.50), pct(waitsAt, 0.90), pct(waitsAt, 0.99), pct(waitsAt, 1), over(waitsAt, 2e6), over(waitsAt, 5e6), over(waitsAt, 20e6))
		t.Logf("  read:    p50 %.2f  p99 %.2f  max %.2f ms, of which on the processor p50 %.2f p99 %.2f max %.2f ms; total: p50 %.2f  p99 %.2f  max %.2f ms",
			pct(readsAt, 0.50), pct(readsAt, 0.99), pct(readsAt, 1), pct(cpuAt, 0.50), pct(cpuAt, 0.99), pct(cpuAt, 1), pct(totals, 0.50), pct(totals, 0.99), pct(totals, 1))
		t.Logf("  over threshold: read CPU > 1 ms: %d; total > 5 ms: %d of %d", over(cpuAt, 1e6), over(totals, 5e6), len(queries))
		var commitMs []int64
		for _, c := range commits {
			commitMs = append(commitMs, c.dur)
		}
		avg := func(t tally) float64 {
			if t.n == 0 {
				return 0
			}
			return ms(t.total) / float64(t.n)
		}
		t.Logf("  flushes: %d (the last %d: min %.0f med %.0f max %.0f ms); a sealed memtable waited for its flush: avg %.0f max %.0f ms",
			commit.n, len(commitMs), pct(commitMs, 0), pct(commitMs, 0.5), pct(commitMs, 1), avg(queueWait), ms(queueWait.max))
		t.Logf("  worker waited for room in the sealed queue: %d of %d seals, %.0f ms in all, longest %.0f ms; sorting out-of-order series took %.0f ms of the commits in all, longest %.0f ms",
			sealWait.n, sealCalls, ms(sealWait.total), ms(sealWait.max), ms(sort.total), ms(sort.max))
		t.Logf("  GC: %d collections, %.1f ms paused in all, %.0f MB allocated", mem1.NumGC-mem0.NumGC, float64(mem1.PauseTotalNs-mem0.PauseTotalNs)/1e6, float64(mem1.TotalAlloc-mem0.TotalAlloc)/1e6)

		// The slowest queries, and what the pipeline was doing.
		var runsMax int64
		for _, q := range queries {
			runsMax = max(runsMax, q.runs)
		}
		order := make([]int, len(queries))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int { return int(queries[b].read - queries[a].read) })
		slowReads := ""
		for _, i := range order[:min(10, len(order))] {
			q := queries[i]
			slowReads += fmt.Sprintf(" %5.2f/%4.2f/%5.0fK/%d", ms(q.read), ms(q.cpu), float64(q.held)/1e3, q.runs)
		}
		t.Logf("  ten slowest reads, wall ms / on the processor ms / rows the memtables hold for the series / runs in them; at most %d runs in a buffer:%s", runsMax, slowReads)
		var late, plain []int64
		for _, q := range queries {
			if q.late {
				late = append(late, q.read)
			} else {
				plain = append(plain, q.read)
			}
		}
		t.Logf("  reads of a series with a late row in a memtable: %d, p50 %.2f p99 %.2f max %.2f ms; the other %d: p50 %.2f p99 %.2f max %.2f ms",
			len(late), pct(late, 0.50), pct(late, 0.99), pct(late, 1), len(plain), pct(plain, 0.50), pct(plain, 0.99), pct(plain, 1))
		slices.SortFunc(order, func(a, b int) int { return int(queries[b].wait - queries[a].wait) })
		for _, i := range order[:min(8, len(order))] {
			q := queries[i]
			what := "nothing"
			for _, s := range waits {
				if s.start-t0 < q.at+q.wait && s.start-t0+s.dur > q.at {
					what = "worker waiting for room"
				}
			}
			for _, s := range commits {
				if s.start-t0 < q.at+q.wait && s.start-t0+s.dur > q.at {
					what += ", a commit running"
				}
			}
			t.Logf("    query at %6.0f ms: barrier %6.2f ms, read %5.2f ms  ->  %s", ms(q.at), ms(q.wait), ms(q.read), what)
		}
		var sealLine, flushLine string
		for _, s := range waits {
			sealLine += fmt.Sprintf("%6.0f:%-5.0f", ms(s.start-t0), ms(s.dur))
		}
		for _, c := range commits {
			if c.dur > 2e6 {
				flushLine += fmt.Sprintf("%6.0f:%-5.0f", ms(c.start-t0), ms(c.dur))
			}
		}
		t.Logf("  worker waits for room (start ms:length ms): %s", sealLine)
		t.Logf("  commits over 2 ms (start ms:length ms): %s", flushLine)
		if len(hsteps) > 0 {
			t.Logf("  commit steps, median ms: encode and write %8.1f | rename %6.1f | manifest %5.1f | swap %5.1f | WAL truncate %5.1f",
				medianStep(hsteps, StepSealed, StepPartsWritten), medianStep(hsteps, StepPartsWritten, StepPartsRenamed),
				medianStep(hsteps, StepPartsRenamed, StepManifestCommitted), medianStep(hsteps, StepManifestCommitted, StepSnapshotSwapped),
				medianStep(hsteps, StepSnapshotSwapped, StepWALTruncated))
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func medianStep(steps [][]int64, from, to CommitStep) float64 {
	var v []int64
	for _, s := range steps {
		if s[from] > 0 && s[to] > 0 {
			v = append(v, s[to]-s[from])
		}
	}
	if len(v) == 0 {
		return 0
	}
	slices.Sort(v)
	return float64(v[len(v)/2]) / 1e6
}
