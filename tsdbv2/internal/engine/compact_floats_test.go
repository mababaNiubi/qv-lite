package engine

import (
	"math"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

func TestCompactFloatsReopenMerge(t *testing.T) {
	dir := t.TempDir()
	pts := make([]Point, 1025)
	for i := range pts {
		pts[i] = Point{"s", int64(i), math.Nextafter(float64(i)/100, math.Inf(1))}
	}
	for phase := range 3 {
		func() {
			enabled := phase == 0
			db, err := openTestTable(dir, Options{CompactFloats: enabled, MaxParts: 1, FlushInterval: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			}()
			want := columncodec.FrameTicks
			if enabled {
				want = columncodec.RepairFrameTicks
			}
			if db.parts.valueOptions.Strategy != want {
				t.Fatal("wrong strategy")
			}
			check := func(lo, hi int) {
				got, err := db.Query("s", int64(lo), int64(hi))
				if err != nil || len(got) != hi-lo+1 {
					t.Fatalf("phase %d: %v, rows %d", phase, err, len(got))
				}
				for i, s := range got {
					p := pts[lo+i]
					if s.Tms != p.Timestamp || math.Float64bits(s.V) != math.Float64bits(p.Value) {
						t.Fatalf("phase %d at %d", phase, lo+i)
					}
				}
			}
			if phase > 0 {
				check(0, len(pts)-1)
			}
			batch := pts
			if phase == 1 {
				pts[512].Value = math.Copysign(0, -1)
				batch = pts[512:513]
			}
			if phase < 2 {
				if err := db.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
				waitAsyncMerges(t, db, 10*time.Second)
			}
			if db.PartCount() != 1 {
				t.Fatal(db.PartCount())
			}
			check(511, 513)
			check(0, len(pts)-1)
		}()
	}
}

func TestCompactFloatsPrecision(t *testing.T) {
	s, err := openPartStore(t.TempDir(), Options{FloatPrecision: 2, CompactFloats: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if !s.valueOptions.Decimal || s.valueOptions.Strategy != columncodec.FrameTicks {
		t.Fatal(s.valueOptions)
	}
}
