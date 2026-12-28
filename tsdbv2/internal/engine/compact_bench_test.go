package engine

import (
	"runtime"
	"testing"
	"time"
)

// BenchmarkMemtableLifecycle includes series registration, publication and Flush.
// Use -benchtime=1x for independent cold databases.
func BenchmarkMemtableLifecycle(b *testing.B) {
	for _, sh := range []benchShape{
		{"million", 1000000, 2, true, false, time.Second},
		{"medium", 100000, 10, false, true, time.Second},
		{"hot", 1000, 1000, false, false, time.Second},
	} {
		b.Run(sh.name, func(b *testing.B) {
			pts := sh.points()
			for i := 0; i < b.N; i++ {
				db, err := openTestTable(b.TempDir(), Options{})
				if err != nil {
					b.Fatal(err)
				}
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				start := time.Now()
				for j := 0; j < len(pts); j += 2000 {
					if err = db.WriteBatch(pts[j:min(len(pts), j+2000)]); err != nil {
						b.Fatal(err)
					}
				}
				if err = db.waitIngest(); err != nil {
					b.Fatal(err)
				}
				pub := time.Since(start)
				if err = db.Flush(); err != nil {
					b.Fatal(err)
				}
				wall := time.Since(start)
				runtime.ReadMemStats(&after)
				s := db.Stats().Seals
				if s.Rows != uint64(len(pts)) {
					b.Fatal(s)
				}
				b.ReportMetric(float64(s.PeakCapacityBytes)/1048576, "MiB/peakTable")
				b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/1048576, "MiB/alloc")
				b.ReportMetric(pub.Seconds(), "s/publish")
				b.ReportMetric(wall.Seconds(), "s/flush")
				b.ReportMetric(float64(s.SeriesSlots), "slots")
				if err = db.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
