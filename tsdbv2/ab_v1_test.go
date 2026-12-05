package tsdbv2

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

// Same-process A/B against the current engine through its public API only.
// Both engines get the workload the v1 benchmark used: point seq goes to tag
// seq mod tags at base + seq milliseconds with value (seq mod 100003) / 100.
// Rounds alternate the engines so machine load hits both alike; the best
// round of each is reported.

type abPoint struct {
	tagIdx int
	ts     int64
	val    float64
}

type abHandle interface {
	write(pts []abPoint) error
	close() error
	queryN(tag string, start, end int64) (int, error)
}

type v1Handle struct {
	db  *v1.DB
	pts []v1.TagPoint
}

func (h *v1Handle) write(pts []abPoint) error {
	h.pts = h.pts[:0]
	for _, p := range pts {
		h.pts = append(h.pts, v1.TagPoint{Tag: abTags[p.tagIdx], Timestamp: p.ts, Value: variant.NewFloat64(p.val)})
	}
	n, err := h.db.WriteBatch("m", h.pts)
	if err != nil {
		return err
	}
	if n != len(pts) {
		return fmt.Errorf("accepted %d of %d points", n, len(pts))
	}
	return nil
}

func (h *v1Handle) close() error { return h.db.Close() }

func (h *v1Handle) queryN(tag string, start, end int64) (int, error) {
	pts, err := h.db.Query("m", tag, start, end, 0, 0, nil)
	return len(pts), err
}

type v2Handle struct {
	db  *DB
	pts []Point
}

func (h *v2Handle) write(pts []abPoint) error {
	h.pts = h.pts[:0]
	for _, p := range pts {
		h.pts = append(h.pts, Point{Tag: abTags[p.tagIdx], Timestamp: p.ts, Value: p.val})
	}
	return h.db.WriteBatch(h.pts)
}

// workerCPU is the CPU time v2's background worker has used so far.
func (h *v2Handle) workerCPU() time.Duration { return time.Duration(h.db.ingest.cpuNanos.Load()) }

// workerCPUer is implemented by the engines that do work on a background
// thread the caller does not pay for.
type workerCPUer interface{ workerCPU() time.Duration }

func openV2(dir string, block int) (abHandle, error) {
	db, err := Open(dir, Options{FlushInterval: -1, FloatPrecision: 2, IngestBlock: block})
	if err != nil {
		return nil, err
	}
	return &v2Handle{db: db}, nil
}

func (h *v2Handle) close() error { return h.db.Close() }

func (h *v2Handle) queryN(tag string, start, end int64) (int, error) {
	rows, err := h.db.Query(tag, start, end)
	return len(rows), err
}

type abEngine struct {
	name string
	open func(dir string, walMB int) (abHandle, error)
}

var abEngines = []abEngine{
	{"v1", func(dir string, walMB int) (abHandle, error) {
		cfg := v1.Config{Path: dir, AsyncFlush: true, MaxStorageTime: 365 * 24 * 60 * 60}
		if walMB > 0 {
			cfg.WalConfig.MaxFileSize = int64(walMB) << 20
		}
		db, err := v1.Open(cfg, context.Background())
		if err != nil {
			return nil, err
		}
		if !slices.Contains(db.TableNames(), "m") {
			if err := db.CreateTable(v1.TableInfo{ColumnAttribute: v1.ColumnAttribute{Name: "m", FloatPrecision: 2}}); err != nil {
				db.Close()
				return nil, err
			}
		}
		return &v1Handle{db: db}, nil
	}},
	{"v2", func(dir string, _ int) (abHandle, error) { return openV2(dir, 0) }},
	// v2 with a smaller or a larger hand-off block. One block is one WAL
	// write, and a query waits for the blocks queued before it.
	{"v2-1k", func(dir string, _ int) (abHandle, error) { return openV2(dir, 1024) }},
	{"v2-2k", func(dir string, _ int) (abHandle, error) { return openV2(dir, 2048) }},
	{"v2-4k", func(dir string, _ int) (abHandle, error) { return openV2(dir, 4096) }},
	{"v2-32k", func(dir string, _ int) (abHandle, error) { return openV2(dir, 32768) }},
}

// abEnginesNamed selects engines by comma-separated name, v1 and v2 by
// default.
func abEnginesNamed(spec string) []abEngine {
	if spec == "" {
		spec = "v1,v2"
	}
	var out []abEngine
	for _, name := range strings.Split(spec, ",") {
		for _, e := range abEngines {
			if e.name == name {
				out = append(out, e)
			}
		}
	}
	return out
}

var abTags []string

const abBase = int64(1_700_000_000_000_000_000)

func abTagCount() int { return len(abTags) }

// abWorkload returns `points` points round-robin over `tags` tags, starting
// at sequence `seq0`. With late set, two percent arrive three cycles late.
func abWorkload(tags, points int, seq0 int, late bool) []abPoint {
	abTags = abTags[:0]
	for i := 0; i < tags; i++ {
		abTags = append(abTags, fmt.Sprintf("plant/sensor/%08d", i))
	}
	pts := make([]abPoint, points)
	for i := range pts {
		seq := seq0 + i
		tag := seq % tags
		ts := abBase + int64(seq)*int64(time.Millisecond)
		if late && (tag+seq/tags)%50 == 49 {
			ts = abBase + int64(seq-3*tags+1)*int64(time.Millisecond)
		}
		pts[i] = abPoint{tagIdx: tag, ts: ts, val: float64(seq%100003) * 0.01}
	}
	return pts
}

func dirSize(dir string) int64 {
	var n int64
	filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n += info.Size()
		}
		return nil
	})
	return n
}

func liveHeap() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

type abRound struct {
	writeWall, closeWall time.Duration
	writeCPU, closeCPU   time.Duration
	disk, heap           int64
	files                string // disk footprint by file name suffix
}

// filesBySuffix sums the directory's file sizes by suffix, which separates
// scratch space such as the WAL from stored data.
func filesBySuffix(dir string) string {
	sums := map[string]int64{}
	filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			ext := filepath.Ext(path)
			if ext == "" {
				ext = filepath.Base(path)
			}
			sums[ext] += info.Size()
		}
		return nil
	})
	keys := make([]string, 0, len(sums))
	for k := range sums {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%.2fMB", k, float64(sums[k])/1e6)
	}
	return strings.Join(parts, " ")
}

// abDrainRound opens a fresh database, writes the workload in batches and
// closes it, which commits everything. Nothing is timed across engines: each
// round measures one engine from open to close.
func abDrainRound(t testing.TB, eng abEngine, pts []abPoint, batch, walMB int) abRound {
	dir := t.TempDir()
	base := liveHeap()
	h, err := eng.open(dir, walMB)
	if err != nil {
		t.Fatal(err)
	}
	var r abRound
	w0, c0 := time.Now(), cpuNanos()
	for start := 0; start < len(pts); start += batch {
		end := min(start+batch, len(pts))
		if err := h.write(pts[start:end]); err != nil {
			t.Fatalf("%s write: %v", eng.name, err)
		}
	}
	w1, c1 := time.Now(), cpuNanos()
	r.writeWall, r.writeCPU = w1.Sub(w0), time.Duration(c1-c0)
	r.heap = int64(liveHeap()) - int64(base)
	w2, c2 := time.Now(), cpuNanos()
	if err := h.close(); err != nil {
		t.Fatalf("%s close: %v", eng.name, err)
	}
	r.closeWall, r.closeCPU = time.Since(w2), time.Duration(cpuNanos()-c2)
	r.disk = dirSize(dir)
	r.files = filesBySuffix(dir)
	return r
}

func better(a, b abRound) abRound {
	if a.writeWall+a.closeWall < b.writeWall+b.closeWall || b.writeWall == 0 {
		return a
	}
	return b
}

// TestABDrainV1 compares end-to-end write-plus-close cost, disk footprint
// and live heap. Enable with QV2_AB=1.
func TestABDrainV1(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run the v1 comparison")
	}
	rounds, _ := strconv.Atoi(os.Getenv("QV2_AB_ROUNDS"))
	if rounds <= 0 {
		rounds = 3
	}
	batches := []int{256}
	if s := os.Getenv("QV2_AB_BATCH"); s != "" {
		batches = batches[:0]
		for _, f := range strings.Split(s, ",") {
			n, _ := strconv.Atoi(strings.TrimSpace(f))
			if n > 0 {
				batches = append(batches, n)
			}
		}
	}
	type scenario struct {
		name  string
		tags  int
		late  bool
		walMB int
	}
	scenarios := []scenario{
		{"single", 1, false, 0},
		{"1000", 1000, false, 0},
		{"10000", 10000, false, 0},
		{"100000", 100000, false, 0},
		{"late10000", 10000, true, 0},
		// The same shapes with an 8 MiB WAL for v1, which makes it flush
		// segments while writing: the default 64 MiB WAL holds a whole
		// million points unflushed. v2 ignores the setting.
		{"1000-wal8", 1000, false, 8},
		{"10000-wal8", 10000, false, 8},
		{"100000-wal8", 100000, false, 8},
	}
	if s := os.Getenv("QV2_AB_SCEN"); s != "" {
		var keep []scenario
		for _, sc := range scenarios {
			if slices.Contains(strings.Split(s, ","), sc.name) {
				keep = append(keep, sc)
			}
		}
		scenarios = keep
	}
	const points = 1_000_000
	engines := abEnginesNamed(os.Getenv("QV2_AB_ENG"))
	t.Logf("%-10s %5s %-6s | %7s %7s %8s | %7s %7s %8s", "scenario", "batch", "engine", "wall s", "cpu s", "speed x", "diskMB", "B/pt", "heapMB")
	for _, batch := range batches {
		for _, sc := range scenarios {
			pts := abWorkload(sc.tags, points, 0, sc.late)
			best := map[string]abRound{}
			for round := 0; round < rounds; round++ {
				order := append([]abEngine(nil), engines...)
				if round%2 == 1 {
					order[0], order[len(order)-1] = order[len(order)-1], order[0]
				}
				for _, eng := range order {
					r := abDrainRound(t, eng, pts, batch, sc.walMB)
					if prev, ok := best[eng.name]; !ok {
						best[eng.name] = r
					} else {
						best[eng.name] = better(prev, r)
					}
				}
			}
			base := best[engines[0].name]
			baseWall := float64(base.writeWall+base.closeWall) / float64(time.Second)
			for _, eng := range engines {
				r := best[eng.name]
				wall := float64(r.writeWall+r.closeWall) / float64(time.Second)
				cpu := float64(r.writeCPU+r.closeCPU) / float64(time.Second)
				t.Logf("%-10s %5d %-6s | %7.3f %7.3f %8.2f | %7.2f %7.3f %8.1f", sc.name, batch, eng.name, wall, cpu, baseWall/wall,
					float64(r.disk)/1e6, float64(r.disk)/points, float64(r.heap)/1e6)
			}
			for _, eng := range engines {
				r := best[eng.name]
				t.Logf("%-10s %5d %-6s   files %s; wall write %v close %v", sc.name, batch, eng.name, r.files,
					r.writeWall.Round(time.Millisecond), r.closeWall.Round(time.Millisecond))
			}
		}
	}
}

// TestABQueryV1 compares a narrow read on the reopened database and the
// read latency distribution while a writer keeps both engines busy.
func TestABQueryV1(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run the v1 comparison")
	}
	const points, batch = 1_000_000, 256
	type scenario struct {
		name     string
		tags     int
		walMB    int
		loadSecs float64
	}
	scenarios := []scenario{
		{"single", 1, 0, 2},
		{"10000", 10000, 0, 2},
		{"100000", 100000, 0, 2},
		{"100000", 100000, 8, 2},
	}
	t.Logf("%-8s %5s %-6s | %11s %6s | %9s %9s %9s %9s | %7s %7s", "scenario", "walMB", "eng", "narrow ms", "rows", "p50 ms", "p99 ms", "p999 ms", "max ms", "sched99", "schedmax")
	engines := abEnginesNamed(os.Getenv("QV2_AB_ENG"))
	for _, sc := range scenarios {
		for _, eng := range engines {
			pts := abWorkload(sc.tags, points, 0, false)
			dir := t.TempDir()
			h, err := eng.open(dir, sc.walMB)
			if err != nil {
				t.Fatal(err)
			}
			for start := 0; start < len(pts); start += batch {
				end := min(start+batch, len(pts))
				if err := h.write(pts[start:end]); err != nil {
					t.Fatalf("%s write: %v", eng.name, err)
				}
			}
			if err := h.close(); err != nil {
				t.Fatalf("%s close: %v", eng.name, err)
			}
			h, err = eng.open(dir, sc.walMB)
			if err != nil {
				t.Fatal(err)
			}
			// Narrow read on the reopened database: one second of tag 0 in
			// the middle of what was written.
			qs := abBase + int64(points/2)*int64(time.Millisecond)
			var narrow []time.Duration
			count := 0
			for i := 0; i < 21; i++ {
				t0 := monotonicNanos()
				n, err := h.queryN(abTags[0], qs, qs+int64(time.Second))
				if err != nil {
					t.Fatalf("%s query: %v", eng.name, err)
				}
				narrow = append(narrow, sinceNanos(t0))
				count = n
			}
			sort.Slice(narrow, func(i, j int) bool { return narrow[i] < narrow[j] })
			narrowMed := narrow[len(narrow)/2]
			// Read latency under a continuous writer.
			more := abWorkload(sc.tags, 8_000_000, points, false)
			stop := make(chan struct{})
			go func() {
				start := 0
				for {
					select {
					case <-stop:
						return
					default:
					}
					end := min(start+batch, len(more))
					if err := h.write(more[start:end]); err != nil {
						return
					}
					start = end
					if start >= len(more) {
						start = 0
					}
				}
			}()
			var lat, overshoot []time.Duration
			deadline := time.Now().Add(time.Duration(sc.loadSecs * float64(time.Second)))
			for time.Now().Before(deadline) {
				s0 := monotonicNanos()
				time.Sleep(2 * time.Millisecond)
				// How late the scheduler woke this goroutine is the floor
				// below which no latency on this machine can be measured.
				overshoot = append(overshoot, max(sinceNanos(s0)-2*time.Millisecond, 0))
				t0 := monotonicNanos()
				if _, err := h.queryN(abTags[0], qs, qs+int64(time.Second)); err != nil {
					t.Fatalf("%s query under load: %v", eng.name, err)
				}
				lat = append(lat, sinceNanos(t0))
			}
			close(stop)
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			pct := func(p float64) time.Duration { return lat[int(p*float64(len(lat)-1))] }
			sort.Slice(overshoot, func(i, j int) bool { return overshoot[i] < overshoot[j] })
			t.Logf("%-8s %5d %-6s | %11.3f %6d | %9.3f %9.3f %9.3f %9.3f | %7.3f %7.3f  (n=%d)", sc.name, sc.walMB, eng.name,
				float64(narrowMed.Nanoseconds())/1e6, count,
				float64(pct(0.50).Nanoseconds())/1e6, float64(pct(0.99).Nanoseconds())/1e6,
				float64(pct(0.999).Nanoseconds())/1e6, float64(lat[len(lat)-1].Nanoseconds())/1e6,
				float64(overshoot[len(overshoot)*99/100].Nanoseconds())/1e6,
				float64(overshoot[len(overshoot)-1].Nanoseconds())/1e6, len(lat))
			if err := h.close(); err != nil {
				t.Fatalf("%s close: %v", eng.name, err)
			}
		}
	}
}
