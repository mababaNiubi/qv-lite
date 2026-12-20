package engine

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// BenchmarkE2E_WriteAndQuery mirrors the V1 single-tag workload: one Write
// per millisecond of sample time, then one materialized full-range query.
// Set QV2_AB=1 and run with -benchtime=1x to measure one complete day.
func BenchmarkE2E_WriteAndQuery(b *testing.B) {
	benchmarkE2EDay(b, 1)
}

func BenchmarkE2E_WriteBatchAndQuery(b *testing.B) {
	for _, width := range []int{512, 8192} {
		b.Run(strconv.Itoa(width), func(b *testing.B) { benchmarkE2EDay(b, width) })
	}
}

const e2eDayPoints = 24 * 60 * 60 * 1000

func writeE2EDay(db *Table, base int64, width int) error {
	if width == 1 {
		for i := range e2eDayPoints {
			ts := base + int64(i)*int64(time.Millisecond)
			if err := db.Write("CPU", ts, 123+float64(i)*0.01); err != nil {
				return err
			}
		}
		return nil
	}
	buf := make([]Point, width)
	for first := 0; first < e2eDayPoints; first += width {
		batch := buf[:min(width, e2eDayPoints-first)]
		for j := range batch {
			i := first + j
			batch[j] = Point{"CPU", base + int64(i)*int64(time.Millisecond), 123 + float64(i)*0.01}
		}
		if err := db.WriteBatch(batch); err != nil {
			return err
		}
	}
	return nil
}

func benchmarkE2EDay(b *testing.B, width int) {
	if os.Getenv("QV2_AB") != "1" {
		b.Skip("set QV2_AB=1 to run the 86.4M-point benchmark")
	}

	const points = e2eDayPoints
	const tag = "CPU"
	var writeTime, queryTime time.Duration
	var dataBytes, totalBytes int64
	b.StopTimer()
	for range b.N {
		dir := b.TempDir()
		db, err := openTestTable(dir, Options{FloatPrecision: 2, Sync: SyncBuffered})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() {
			if db != nil {
				_ = db.Close()
			}
		})

		base := time.Now().UTC().Truncate(24 * time.Hour).UnixNano()
		b.StartTimer()
		start := monotonicNanos()
		if err := writeE2EDay(db, base, width); err != nil {
			b.Fatal(err)
		}
		wrote := sinceNanos(start)
		start = monotonicNanos()
		rows, err := db.Query(tag, base-100, base+points*int64(time.Millisecond)+100)
		read := sinceNanos(start)
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
		db = nil
		b.StopTimer()

		if len(rows) != points {
			b.Fatalf("full-range query returned %d rows, want %d", len(rows), points)
		}
		for i, row := range rows {
			want := Sample{Tms: base + int64(i)*int64(time.Millisecond), V: float64(12300+i) / 100}
			if row != want {
				b.Fatalf("row %d: got %+v, want %+v", i, row, want)
			}
		}
		data, _ := storageFootprint(b, filepath.Join(testTableDir(dir), "data"))
		total, _ := storageFootprint(b, dir)
		b.Logf("write %v, query %v, %d rows, %d data bytes, %d total bytes", wrote, read, len(rows), data, total)
		checkE2EWindows(b, dir, base)
		writeTime += wrote
		queryTime += read
		dataBytes += data
		totalBytes += total
	}
	n := float64(b.N) * points
	b.ReportMetric(n/writeTime.Seconds(), "write-pts/s")
	b.ReportMetric(n/queryTime.Seconds(), "query-pts/s")
	b.ReportMetric(float64(dataBytes)/n, "data-B/pt")
	b.ReportMetric(float64(totalBytes)/n, "total-B/pt")
}
