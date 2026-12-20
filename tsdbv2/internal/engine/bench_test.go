package engine

import (
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"testing"
	"time"
)

// benchShape is a write workload. `shared` polls every series at the same
// instants; otherwise each series is one millisecond later than the
// previous one, as in the v1 benchmark. `noisy` replaces the linear value
// ramp by a random walk with two decimals.
type benchShape struct {
	name          string
	series, rows  int
	shared, noisy bool
	// step is the sampling period; it decides how many hourly partitions a
	// workload spans and therefore how many parts one flush writes.
	step time.Duration
}

func (sh benchShape) points() []Point {
	tags := make([]string, sh.series)
	for i := range tags {
		tags[i] = fmt.Sprintf("plant/sensor/%08d", i)
	}
	rng := rand.New(rand.NewPCG(7, 8))
	walk := make([]float64, sh.series)
	pts := make([]Point, 0, sh.series*sh.rows)
	for k := 0; k < sh.rows; k++ {
		for i := 0; i < sh.series; i++ {
			ts := testBase + int64(k)*int64(sh.step)
			if !sh.shared {
				ts += int64(i) * int64(time.Millisecond)
			}
			v := float64(i*sh.rows+k) * 0.01
			if sh.noisy {
				walk[i] += float64(rng.Int64N(101)-50) * 0.01
				v = 20 + walk[i]
			}
			pts = append(pts, Point{Tag: tags[i], Timestamp: ts, Value: v})
		}
	}
	return pts
}

var benchShapes = []benchShape{
	{"sparse10-shared", 100000, 10, true, false, time.Second},
	{"sparse10-distinct", 100000, 10, false, false, time.Second},
	{"sparse3-distinct", 100000, 3, false, false, time.Second},
	{"noisy10-distinct", 100000, 10, false, true, time.Second},
	{"dense", 1, 1000000, true, false, time.Millisecond},
	// The v1 benchmark's shapes at low and middle cardinality: every point
	// one millisecond after the previous one, so a series is polled every
	// `series` milliseconds.
	{"ab1000", 1000, 1000, false, false, time.Millisecond},
	{"ab10000", 10000, 100, false, false, time.Millisecond},
}

type benchConfig struct {
	workers                int
	nocompress, noBufCache bool
	smallBlocks            bool // hand the worker one batch at a time
}

type benchResult struct {
	ingestWall, flushWall time.Duration
	ingestCPU, flushCPU   time.Duration
	partBytes             int64
	ingestAllocs          uint64 // heap allocations during ingest
}

// measureOnce writes the workload in batches of 256 and commits it, timing
// ingest and flush separately in wall time and in process CPU time.
func measureOnce(tb testing.TB, pts []Point, cfg benchConfig) benchResult {
	opts := Options{FlushInterval: -1, FloatPrecision: 2, CompressWorkers: cfg.workers}
	if cfg.smallBlocks {
		opts.IngestBlock = 256
	}
	db, err := openTestTable(tb.TempDir(), opts)
	if err != nil {
		tb.Fatal(err)
	}
	db.parts.noCompress, db.noBufCache = cfg.nocompress, cfg.noBufCache
	var r benchResult
	var ms runtime.MemStats
	w0, c0 := time.Now(), cpuNanos()
	runtime.ReadMemStats(&ms)
	m0 := ms.Mallocs
	for start := 0; start < len(pts); start += 256 {
		end := min(start+256, len(pts))
		if err := db.WriteBatch(pts[start:end]); err != nil {
			tb.Fatal(err)
		}
	}
	runtime.ReadMemStats(&ms)
	w1, c1 := time.Now(), cpuNanos()
	r.ingestAllocs = ms.Mallocs - m0
	if err := db.Flush(); err != nil {
		tb.Fatal(err)
	}
	w2, c2 := time.Now(), cpuNanos()
	r.ingestWall, r.flushWall = w1.Sub(w0), w2.Sub(w1)
	r.ingestCPU, r.flushCPU = time.Duration(c1-c0), time.Duration(c2-c1)
	r.partBytes = db.Stats().PartBytes
	db.Close()
	return r
}

func reportRow(b *testing.B, rows float64, r benchResult) {
	b.ReportMetric(float64(r.ingestWall.Nanoseconds())/rows, "ns/row-ingest")
	b.ReportMetric(float64(r.flushWall.Nanoseconds())/rows, "ns/row-flush")
	b.ReportMetric(float64(r.ingestCPU.Nanoseconds())/rows, "cpu-ns/row-ingest")
	b.ReportMetric(float64(r.ingestAllocs)/rows, "allocs/row-ingest")
	b.ReportMetric(float64(r.flushCPU.Nanoseconds())/rows, "cpu-ns/row-flush")
	b.ReportMetric(float64(r.partBytes)/rows, "B/row-disk")
	b.ReportMetric(rows/(r.ingestWall+r.flushWall).Seconds()/1e6, "Mrows/s")
}

func sumResults(rs []benchResult) benchResult {
	var t benchResult
	for _, r := range rs {
		t.ingestWall += r.ingestWall
		t.flushWall += r.flushWall
		t.ingestCPU += r.ingestCPU
		t.flushCPU += r.flushCPU
		t.partBytes += r.partBytes
		t.ingestAllocs += r.ingestAllocs
	}
	return t
}

func BenchmarkWriteFlush(b *testing.B) {
	par := runtime.NumCPU()
	for _, sh := range benchShapes {
		pts := sh.points()
		configs := []struct {
			name string
			cfg  benchConfig
		}{
			{"serial", benchConfig{workers: 1}},
			{"serial-nocompress", benchConfig{workers: 1, nocompress: true}},
			{"serial-nobufcache", benchConfig{workers: 1, noBufCache: true}},
			{fmt.Sprintf("parallel%d", par), benchConfig{workers: par}},
		}
		for _, c := range configs {
			b.Run(sh.name+"/"+c.name, func(b *testing.B) {
				var rs []benchResult
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rs = append(rs, measureOnce(b, pts, c.cfg))
				}
				b.StopTimer()
				reportRow(b, float64(b.N*len(pts)), sumResults(rs))
			})
		}
	}
}

// BenchmarkVariantsInterleaved runs the ingest variants in alternating
// rounds inside one process and reports the best round of each, which is
// the comparison to trust on a machine with other load.
func BenchmarkVariantsInterleaved(b *testing.B) {
	const rounds = 5
	// QV2_SHAPE picks the workload by name; sparse10-distinct by default.
	sh := benchShapes[1]
	if name := os.Getenv("QV2_SHAPE"); name != "" {
		sh = benchShape{}
		for _, c := range benchShapes {
			if c.name == name {
				sh = c
			}
		}
		if sh.name == "" {
			b.Fatalf("unknown shape %q", name)
		}
	}
	pts := sh.points()
	variants := []struct {
		name string
		cfg  benchConfig
	}{
		{"staged", benchConfig{workers: 1}},
		{"perbatch", benchConfig{workers: 1, smallBlocks: true}},
		{"parallel", benchConfig{workers: runtime.NumCPU()}},
	}
	best := make([]benchResult, len(variants))
	for i := range best {
		best[i].ingestCPU, best[i].flushCPU = 1<<60, 1<<60
	}
	for i := 0; i < b.N; i++ {
		for round := 0; round < rounds; round++ {
			for v, variant := range variants {
				r := measureOnce(b, pts, variant.cfg)
				if r.ingestCPU+r.flushCPU < best[v].ingestCPU+best[v].flushCPU {
					best[v] = r
				}
			}
		}
	}
	rows := float64(len(pts))
	for v, variant := range variants {
		r := best[v]
		b.ReportMetric(float64(r.ingestCPU.Nanoseconds())/rows, variant.name+":cpu-ns/row-in")
		b.ReportMetric(float64(r.flushCPU.Nanoseconds())/rows, variant.name+":cpu-ns/row-fl")
		b.ReportMetric(float64(r.flushWall.Nanoseconds())/rows, variant.name+":ns/row-fl")
		b.ReportMetric(float64(r.ingestAllocs)/rows, variant.name+":allocs/row")
		b.ReportMetric(float64(r.ingestWall.Nanoseconds())/rows, variant.name+":ns/row-in")
		b.ReportMetric(float64(r.partBytes)/rows, variant.name+":B/row")
	}
}

// openBenchDB writes one workload and commits it, for read benchmarks.
func openBenchDB(tb testing.TB, sh benchShape) *Table {
	db, err := openTestTable(tb.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	for _, p := range sh.points() {
		if err := db.Write(p.Tag, p.Timestamp, p.Value); err != nil {
			tb.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		tb.Fatal(err)
	}
	return db
}

func BenchmarkQuery(b *testing.B) {
	// Read a one-second window at the middle of the series, then the full series.
	for _, sh := range []benchShape{benchShapes[0], benchShapes[4]} {
		db := openBenchDB(b, sh)
		tag := fmt.Sprintf("plant/sensor/%08d", sh.series-1)
		start := testBase + int64(sh.rows/2)*int64(sh.step)
		got, err := db.Query(tag, start, start+int64(time.Second))
		if err != nil {
			b.Fatal(err)
		}
		want := min(1+int(time.Second/sh.step), sh.rows-sh.rows/2)
		if len(got) != want {
			b.Fatalf("narrow read: %d rows, want %d", len(got), want)
		}
		b.Run(sh.name+"/narrow", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := db.Query(tag, start, start+int64(time.Second)); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(sh.name+"/scan", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(tag, 0, 1<<62)
				if err != nil || len(rows) != sh.rows {
					b.Fatalf("scan: %d rows err %v", len(rows), err)
				}
			}
		})
		db.Close()
	}
}
