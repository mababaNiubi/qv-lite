package engine

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	v1 "github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

// Use the public V1 API and its original E2E settings, with the result
// limit raised to a complete day. Report deviations from the same rounded
// values that the V2 benchmark checks.
func BenchmarkV1FullDay(b *testing.B) {
	if os.Getenv("QV2_AB") != "1" {
		b.Skip("set QV2_AB=1 to run the 86.4M-point benchmark")
	}
	for _, width := range []int{1, 512, 8192} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			b.StopTimer()
			for range b.N {
				runV1FullDay(b, width)
			}
		})
	}
}

func runV1FullDay(b *testing.B, width int) {
	b.Helper()
	const table = "eu12"
	dir := b.TempDir()
	db, err := v1.Open(v1.Config{
		Path: dir, MaxQueryPoints: e2eDayPoints, AsyncFlush: true, MaxStorageTime: 365 * 24 * 60 * 60,
		WalConfig: v1.WalConfig{MaxFileSize: 256 << 20, CloseBuffer: true},
	}, context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	if err := db.CreateTable(v1.TableInfo{ColumnAttribute: v1.ColumnAttribute{Name: table, FloatPrecision: 2}}); err != nil {
		b.Fatal(err)
	}
	base := time.Now().UTC().Truncate(24 * time.Hour).UnixNano()
	b.StartTimer()
	start := monotonicNanos()
	if err := writeV1Day(db, table, base, width); err != nil {
		b.Fatal(err)
	}
	writeTime := sinceNanos(start)
	start = monotonicNanos()
	rows, err := db.QueryAll(table, "CPU", base-100, base+e2eDayPoints*int64(time.Millisecond)+100, nil)
	readTime := sinceNanos(start)
	if err != nil {
		b.Fatal(err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db = nil
	b.StopTimer()
	if len(rows) != e2eDayPoints {
		b.Fatalf("full-range query returned %d rows, want %d", len(rows), e2eDayPoints)
	}
	wrong := 0
	var maxDelta float64
	for i, r := range rows {
		v, err := r.V.AsFloat64()
		if err != nil || r.Tms != base+int64(i)*int64(time.Millisecond) || math.IsNaN(v) {
			b.Fatalf("invalid V1 row %d: time %d, value %v, error %v", i, r.Tms, v, err)
		}
		delta := math.Abs(v - float64(12300+i)/100)
		if delta > 1e-8 {
			wrong++
			maxDelta = max(maxDelta, delta)
		}
	}
	data, _ := storageFootprint(b, filepath.Join(dir, table, "data"))
	total, _ := storageFootprint(b, dir)
	b.Logf("write %v, query %v, %d rows, %d data bytes, %d total bytes", writeTime, readTime, len(rows), data, total)
	if wrong != 0 {
		b.Errorf("nearest rounding differs at %d values, max delta %.8f", wrong, maxDelta)
	}
}

func writeV1Day(db *v1.DB, table string, base int64, width int) error {
	if width == 1 {
		for i := range e2eDayPoints {
			ok, err := db.Write(table, "CPU", base+int64(i)*int64(time.Millisecond), variant.NewFloat64(123+float64(i)*0.01))
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("V1 refused point %d", i)
			}
		}
		return nil
	}
	buf := make([]v1.TagPoint, width)
	for first := 0; first < e2eDayPoints; first += width {
		batch := buf[:min(width, e2eDayPoints-first)]
		for j := range batch {
			i := first + j
			batch[j] = v1.TagPoint{Tag: "CPU", Timestamp: base + int64(i)*int64(time.Millisecond), Value: variant.NewFloat64(123 + float64(i)*0.01)}
		}
		n, err := db.WriteBatch(table, batch)
		if err != nil {
			return err
		}
		if n != len(batch) {
			return fmt.Errorf("V1 accepted %d of %d points", n, len(batch))
		}
	}
	return nil
}
