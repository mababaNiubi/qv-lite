package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Cost breakdown of the two engines from outside: wall time, CPU time split
// into user and kernel, the process's I/O operations and bytes, and the
// garbage collector's work. The counters are process-wide, so the engines
// run one after another and every phase is sampled on its own.

// costPoint is one reading of every counter.
type costPoint struct {
	mono                int64
	user, kernel        time.Duration
	io                  ioCounts
	numGC               uint32
	pause               time.Duration
	totalAlloc, mallocs uint64
	heapAlloc           uint64
}

func sampleCost() costPoint {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	pt := processTimes()
	return costPoint{
		mono: monotonicNanos(), user: pt.user, kernel: pt.kernel, io: ioCounters(),
		numGC: ms.NumGC, pause: time.Duration(ms.PauseTotalNs),
		totalAlloc: ms.TotalAlloc, mallocs: ms.Mallocs, heapAlloc: ms.HeapAlloc,
	}
}

// costPhase is what one phase consumed: the difference of two readings.
type costPhase struct {
	wall, user, kernel  time.Duration
	io                  ioCounts
	numGC               uint32
	pause               time.Duration
	totalAlloc, mallocs uint64
}

func costBetween(a, b costPoint) costPhase {
	sub := func(x, y uint64) uint64 {
		return max(x-y, 0)
	}
	return costPhase{
		wall: max(time.Duration(b.mono-a.mono), 0), user: b.user - a.user, kernel: b.kernel - a.kernel,
		io: ioCounts{
			sub(b.io.readOps, a.io.readOps), sub(b.io.writeOps, a.io.writeOps), sub(b.io.otherOps, a.io.otherOps),
			sub(b.io.readBytes, a.io.readBytes), sub(b.io.writeBytes, a.io.writeBytes), sub(b.io.otherBytes, a.io.otherBytes),
		},
		numGC:      b.numGC - a.numGC,
		pause:      b.pause - a.pause,
		totalAlloc: sub(b.totalAlloc, a.totalAlloc),
		mallocs:    sub(b.mallocs, a.mallocs),
	}
}

func (p costPhase) cpu() time.Duration { return p.user + p.kernel }

type costRun struct {
	open, write, close costPhase
	heap, disk         uint64
}

// costRound runs one engine on the workload: open and write, then close,
// sampling the counters around each phase. The collector is run to
// completion first, so the previous engine's garbage is not charged here.
func costRound(tb testing.TB, eng abEngine, pts []abPoint, walMB int) costRun {
	dir := tb.TempDir()
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	c0 := sampleCost()
	h, err := eng.open(dir, walMB)
	if err != nil {
		tb.Fatal(err)
	}
	c1 := sampleCost()
	for start := 0; start < len(pts); start += 256 {
		if err := h.write(pts[start:min(start+256, len(pts))]); err != nil {
			tb.Fatalf("%s write: %v", eng.name, err)
		}
	}
	c2 := sampleCost()
	if err := h.close(); err != nil {
		tb.Fatalf("%s close: %v", eng.name, err)
	}
	c3 := sampleCost()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return costRun{open: costBetween(c0, c1), write: costBetween(c1, c2), close: costBetween(c2, c3), heap: ms.HeapAlloc, disk: uint64(dirSize(dir))}
}

func ms(v float64) string { return fmt.Sprintf("%5.0f", v/1e6) }

func mb(b uint64) string { return fmt.Sprintf("%6.1f", float64(b)/1e6) }

// TestABCostBreakdown prints, per engine and phase, wall, user and kernel
// CPU, GC cycles and pauses, allocation, and I/O operations and bytes.
// Enable with QV2_AB=1. Rounds alternate the engines and every number is
// the median over the rounds, so one lucky or unlucky round cannot decide.
func TestABCostBreakdown(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run the v1 comparison")
	}
	rounds := 9
	if n, _ := strconv.Atoi(os.Getenv("QV2_AB_ROUNDS")); n > 0 {
		rounds = n
	}
	const points = 1_000_000
	type scenario struct {
		name  string
		tags  int
		walMB int
	}
	scenarios := []scenario{{"1000", 1000, 0}, {"10000", 10000, 0}, {"100000", 100000, 0}, {"1000-wal8", 1000, 8}, {"100000-wal8", 100000, 8}}
	if s := os.Getenv("QV2_AB_SCEN"); s != "" {
		var keep []scenario
		for _, sc := range scenarios {
			if strings.Contains(","+s+",", ","+sc.name+",") {
				keep = append(keep, sc)
			}
		}
		scenarios = keep
	}
	engines := abEnginesNamed(os.Getenv("QV2_AB_ENG"))
	for _, sc := range scenarios {
		pts := abWorkload(sc.tags, points, 0, false)
		runs := map[string][]costRun{}
		for round := 0; round < rounds; round++ {
			order := append([]abEngine(nil), engines...)
			if round%2 == 1 {
				order[0], order[len(order)-1] = order[len(order)-1], order[0]
			}
			for _, eng := range order {
				runs[eng.name] = append(runs[eng.name], costRound(t, eng, pts, sc.walMB))
			}
		}
		t.Logf("%-10s %-6s | open: wall user kern otherOps | write: wall user kern | close: wall user kern | GC n pause | alloc MB Mobjs | write I/O ops MB | close I/O ops MB | read ops | heap MB disk MB",
			sc.name, "engine")
		med := func(name string, pick func(r costRun) float64) float64 {
			var v []float64
			for _, r := range runs[name] {
				v = append(v, pick(r))
			}
			sortFloats(v)
			return v[len(v)/2]
		}
		for _, eng := range engines {
			n := eng.name
			t.Logf("%-10s %-6s | %21s %5s %5s %8.0f | %12s %5s %5s | %8s %5s %5s | %6.0f %5.1f | %9.1f %6.2f | %12.0f %6.1f | %11.0f %6.1f | %8.0f | %7.1f %6.1f",
				sc.name, n,
				ms(med(n, func(r costRun) float64 { return float64(r.open.wall) })),
				ms(med(n, func(r costRun) float64 { return float64(r.open.user) })),
				ms(med(n, func(r costRun) float64 { return float64(r.open.kernel) })),
				med(n, func(r costRun) float64 { return float64(r.open.io.otherOps + r.open.io.writeOps + r.open.io.readOps) }),
				ms(med(n, func(r costRun) float64 { return float64(r.write.wall) })),
				ms(med(n, func(r costRun) float64 { return float64(r.write.user) })),
				ms(med(n, func(r costRun) float64 { return float64(r.write.kernel) })),
				ms(med(n, func(r costRun) float64 { return float64(r.close.wall) })),
				ms(med(n, func(r costRun) float64 { return float64(r.close.user) })),
				ms(med(n, func(r costRun) float64 { return float64(r.close.kernel) })),
				med(n, func(r costRun) float64 { return float64(r.write.numGC + r.close.numGC) }),
				med(n, func(r costRun) float64 { return float64(r.write.pause+r.close.pause) / 1e6 }),
				med(n, func(r costRun) float64 { return float64(r.write.totalAlloc+r.close.totalAlloc) / 1e6 }),
				med(n, func(r costRun) float64 { return float64(r.write.mallocs+r.close.mallocs) / 1e6 }),
				med(n, func(r costRun) float64 { return float64(r.write.io.writeOps) }),
				med(n, func(r costRun) float64 { return float64(r.write.io.writeBytes) / 1e6 }),
				med(n, func(r costRun) float64 { return float64(r.close.io.writeOps) }),
				med(n, func(r costRun) float64 { return float64(r.close.io.writeBytes) / 1e6 }),
				med(n, func(r costRun) float64 { return float64(r.write.io.readOps + r.close.io.readOps) }),
				med(n, func(r costRun) float64 { return float64(r.heap) / 1e6 }),
				med(n, func(r costRun) float64 { return float64(r.disk) / 1e6 }))
		}
	}
}

func sortFloats(v []float64) {
	slices.Sort(v)
}

// TestABCostLongWindow measures whole runs, open through close, over many
// consecutive iterations. Ten runs give the CPU-time counters more than a
// hundred booking steps, and the cycle counter is read as a second opinion.
// Enable with QV2_AB=1.
func TestABCostLongWindow(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run the v1 comparison")
	}
	const loops = 10
	rounds := 2
	if n, _ := strconv.Atoi(os.Getenv("QV2_AB_ROUNDS")); n > 0 {
		rounds = n
	}
	engines := abEnginesFor(os.Getenv("QV2_AB_ENG"), openProfiled)
	// QV2_AB_WALMB limits v1's WAL so that it flushes segments while
	// writing; v2 ignores it.
	walMB, _ := strconv.Atoi(os.Getenv("QV2_AB_WALMB"))
	// QV2_AB_MILLION is how many million points one open-write-close run
	// writes. Above about 2.5 v1's default WAL fills up, so it flushes
	// segments the way a long-running deployment does.
	millions := 1
	if n, _ := strconv.Atoi(os.Getenv("QV2_AB_MILLION")); n > 0 {
		millions = n
	}
	for _, tags := range []int{1000, 10000, 100000} {
		pts := abWorkload(tags, millions*1_000_000, 0, false)
		type totals struct {
			wall, cpu time.Duration
			caller    time.Duration // CPU of the thread that calls WriteBatch and Close
			worker    time.Duration // CPU of v2's background worker
			cycles    uint64
			writeOps  uint64
			writeMB   float64
		}
		sum := map[string][]totals{}
		for round := 0; round < rounds; round++ {
			order := append([]abEngine(nil), engines...)
			if round%2 == 1 {
				order[0], order[len(order)-1] = order[len(order)-1], order[0]
			}
			for _, eng := range order {
				runtime.GC()
				time.Sleep(30 * time.Millisecond)
				var wc time.Duration
				c0, k0, i0 := sampleCost(), procCycles(), ioCounters()
				// The caller stays on one OS thread, so its own CPU time
				// can be read: what is left of the process CPU ran elsewhere.
				runtime.LockOSThread()
				t0 := threadTimes()
				for i := 0; i < loops; i++ {
					dir := t.TempDir()
					h, err := eng.open(dir, walMB)
					if err != nil {
						t.Fatal(err)
					}
					for start := 0; start < len(pts); start += 256 {
						if err := h.write(pts[start:min(start+256, len(pts))]); err != nil {
							t.Fatalf("%s write: %v", eng.name, err)
						}
					}
					if err := h.close(); err != nil {
						t.Fatalf("%s close: %v", eng.name, err)
					}
					if w, ok := h.(workerCPUer); ok {
						wc += w.workerCPU()
					}
				}
				t1 := threadTimes()
				runtime.UnlockOSThread()
				c1, k1, i1 := sampleCost(), procCycles(), ioCounters()
				// t.TempDir's own file operations are excluded by not
				// counting them: the I/O figures are taken around the loop.
				sum[eng.name] = append(sum[eng.name], totals{
					wall: time.Duration(c1.mono - c0.mono), cpu: c1.user - c0.user + c1.kernel - c0.kernel,
					caller: t1.user - t0.user + t1.kernel - t0.kernel,
					cycles: k1 - k0, writeOps: i1.writeOps - i0.writeOps, writeMB: float64(i1.writeBytes-i0.writeBytes) / 1e6,
					worker: wc,
				})
			}
		}
		t.Logf("%-7s %-6s | %22s | %20s | %26s | %22s | %10s | %7s | %6s", "tags", "engine",
			"wall ms per 1M points", "CPU ms (user+kernel)", "of it on caller thread ms", "of it on worker ms", "Mcycles", "wr ops", "wr MB")
		for _, eng := range engines {
			var tw, tc, tl, twk time.Duration
			var kc, wo uint64
			var wmb float64
			for _, x := range sum[eng.name] {
				tw += x.wall
				tc += x.cpu
				tl += x.caller
				twk += x.worker
				kc += x.cycles
				wo += x.writeOps
				wmb += x.writeMB
			}
			n := float64(len(sum[eng.name]) * loops * millions)
			t.Logf("%-7d %-6s | %22.0f | %20.1f | %26.1f | %22.1f | %10.0f | %7d | %6.1f",
				tags, eng.name, float64(tw.Microseconds())/1000/n, float64(tc.Microseconds())/1000/n,
				float64(tl.Microseconds())/1000/n, float64(twk.Microseconds())/1000/n, float64(kc)/1e6/n, wo/uint64(len(sum[eng.name])*loops), wmb/n)
		}
	}
}

// benchWriteClose is the same workload for either engine, for profiling.
func benchWriteClose(b *testing.B, name string, tags int) {
	eng := abEnginesNamed(name)[0]
	pts := abWorkload(tags, 1_000_000, 0, false)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dir := b.TempDir()
		h, err := eng.open(dir, 0)
		if err != nil {
			b.Fatal(err)
		}
		for start := 0; start < len(pts); start += 256 {
			if err := h.write(pts[start:min(start+256, len(pts))]); err != nil {
				b.Fatal(err)
			}
		}
		if err := h.close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkV1WriteClose(b *testing.B) { benchWriteClose(b, "v1", 1000) }

func BenchmarkV2WriteClose(b *testing.B) { benchWriteClose(b, "v2", 1000) }

// TestV2CommitPhases times the steps of the commit that Close triggers on
// the 1000-tag workload, and the bare file operations it needs, so that
// compute and file-system latency can be told apart.
func TestV2CommitPhases(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	pts := abWorkload(1000, 1_000_000, 0, false)
	write := func(db *Table) {
		b := make([]Point, 0, 256)
		for _, p := range pts {
			b = append(b, Point{Tag: abTags[p.tagIdx], Timestamp: p.TS, Value: p.val})
			if len(b) == 256 {
				if err := db.WriteBatch(b); err != nil {
					t.Fatal(err)
				}
				b = b[:0]
			}
		}
	}
	t.Logf("commit step durations in ms: seal>parts-written (encode, compress, write .tmp) | >renamed | >manifest | >swapped | >wal-truncated | Close total")
	for round := 0; round < 4; round++ {
		dir := t.TempDir()
		db, err := openTestTable(dir, Options{FlushInterval: -1, FloatPrecision: 2})
		if err != nil {
			t.Fatal(err)
		}
		var at [8]int64
		db.CommitHook = func(s CommitStep) error {
			at[s] = monotonicNanos()
			return nil
		}
		write(db)
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		t1 := monotonicNanos()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		t2 := monotonicNanos()
		st := db.Stats()
		d := func(a, b int64) float64 { return float64(b-a) / 1e6 }
		t.Logf("round %d: %6.1f | %5.1f | %5.1f | %5.1f | %5.1f | %5.1f   (part %.0f KB, %d parts)", round,
			d(at[StepSealed], at[StepPartsWritten]), d(at[StepPartsWritten], at[StepPartsRenamed]),
			d(at[StepPartsRenamed], at[StepManifestCommitted]), d(at[StepManifestCommitted], at[StepSnapshotSwapped]),
			d(at[StepSnapshotSwapped], at[StepWALTruncated]), d(t1, t2), float64(st.PartBytes)/1e3, st.PartsWritten)
	}

	// The same file operations with no data work: create, write 40 KB,
	// close, rename.
	var durs []time.Duration
	for i := 0; i < 12; i++ {
		dir := t.TempDir()
		tmp := filepath.Join(dir, "x.tmp")
		t0 := monotonicNanos()
		f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		f.Write(make([]byte, 40<<10))
		f.Close()
		if err := os.Rename(tmp, filepath.Join(dir, "x.part")); err != nil {
			t.Fatal(err)
		}
		durs = append(durs, sinceNanos(t0))
	}
	sortDurations(durs)
	t.Logf("bare file operation (create + write 40 KB + close + rename): median %v, max %v", durs[len(durs)/2], durs[len(durs)-1])
}

func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j] < d[j-1]; j-- {
			d[j], d[j-1] = d[j-1], d[j]
		}
	}
}
