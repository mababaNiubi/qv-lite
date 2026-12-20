package engine

import (
	"math"
	"strconv"
	"testing"
)

func TestExtremeFloatsAcrossStorage(t *testing.T) {
	for _, precision := range []int{0, 1, 2, 7} {
		t.Run(strconv.Itoa(precision), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FloatPrecision: precision, FlushInterval: -1, MaxParts: 1}
			open := func() *Table {
				db, err := openTestTable(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				return db
			}
			values := []float64{math.MaxFloat64, -math.MaxFloat64, math.Inf(1), math.Inf(-1),
				math.Float64frombits(0x7ff0000000000017), math.Float64frombits(0xfff80000000000ab),
				math.Copysign(0, -1), -math.SmallestNonzeroFloat64, 1.125, math.MaxFloat64}
			want := append([]float64(nil), values...)
			if precision > 0 {
				want[7] = math.Copysign(0, -1)
			}
			switch precision {
			case 1:
				want[8] = 1.1
			case 2:
				want[8] = 1.13
			}
			base := int64(math.MaxInt64) - int64(len(values)-1)
			points := make([]Point, len(values))
			for i, v := range values {
				points[i] = Point{"sensor", base + int64(i), v}
			}
			db := open()
			verify := func(stage string) {
				t.Helper()
				rows, err := db.Query("sensor", base, math.MaxInt64)
				if err != nil || len(rows) != len(want) {
					t.Fatalf("%s: returned %d rows, %v", stage, len(rows), err)
				}
				for i, row := range rows {
					if row.Tms != points[i].Timestamp || math.Float64bits(row.V) != math.Float64bits(want[i]) {
						t.Fatalf("%s row %d: ts=%d bits=%016x, want ts=%d bits=%016x", stage, i,
							row.Tms, math.Float64bits(row.V), points[i].Timestamp, math.Float64bits(want[i]))
					}
				}
				last, ok, err := db.QueryLatest("sensor")
				if err != nil || !ok || last.Tms != math.MaxInt64 || last.V != math.MaxFloat64 {
					t.Fatalf("%s latest: %v, %t, %v", stage, last, ok, err)
				}
			}
			if err := db.WriteBatch(points); err != nil {
				t.Fatal(err)
			}
			verify("memory")
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			db.abandon()
			db = open()
			verify("WAL replay")
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			verify("flushed")
			if err := db.WriteBatch(points[:1]); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if db.Stats().Merges != 1 {
				t.Fatal("expected the second flush to compact the partition")
			}
			db = open()
			verify("reopened after compaction")
		})
	}
}
