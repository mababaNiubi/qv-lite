package engine

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb/columncodec"
)

func TestDefaultFloatEncodingReopenMerge(t *testing.T) {
	dir := t.TempDir()
	pts := make([]Point, 1025)
	for i := range pts {
		pts[i] = Point{"s", int64(i), math.Nextafter(float64(i)/100, math.Inf(1))}
	}
	for phase := range 3 {
		func() {

			db, err := openTestTable(dir, Options{maxParts: 1, FlushInterval: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			}()
			want := columncodec.RepairFrameTicks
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

func TestDefaultFloatEncodingPrecision(t *testing.T) {
	s, err := openPartStore(t.TempDir(), Options{FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if !s.valueOptions.Decimal || s.valueOptions.Strategy != columncodec.FrameTicks {
		t.Fatal(s.valueOptions)
	}
}

func TestTickSetCommitRecovery(t *testing.T) {
	opts := Options{maxParts: 1, FlushInterval: -1, Sync: Synced}
	for step := StepSealed; step <= StepWALTruncated; step++ {
		dir := t.TempDir()
		open := func() *Table {
			db, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			return db
		}
		db := open()
		points := make([]Point, 1024)
		for i := range points {
			j := i % 512
			v := (j*173%439)*100 - 21000 + j%3
			if j == 490 {
				v += 50000000
			}
			points[i] = Point{"set", int64(i), float64(v) / 100}
		}
		if err := db.WriteBatch(points[:512]); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := db.WriteBatch(points[512:]); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Query("set", 0, 1023); err != nil {
			t.Fatal(err)
		}
		hook := new(crashHook)
		hook.step.Store(int32(step))
		db.CommitHook = hook.call
		if err := db.Flush(); !errors.Is(err, errCrash) {
			t.Fatalf("step %d: %v", step, err)
		}
		db.abandon()
		for round := range 2 {
			db = open()
			got, err := db.Query("set", 0, 1023)
			if err != nil || len(got) != len(points) {
				t.Fatalf("step %d: %d rows %v", step, len(got), err)
			}
			for i, s := range got {
				if s.Tms != int64(i) || math.Float64bits(s.V) != math.Float64bits(points[i].Value) {
					t.Fatalf("step %d row %d", step, i)
				}
			}
			if round == 0 {
				points[490].Value = math.Copysign(0, -1)
				if err := db.WriteBatch(points[490:491]); err != nil {
					t.Fatal(err)
				}
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
				waitAsyncMerges(t, db, 10*time.Second)
				if db.PartCount() != 1 {
					t.Fatal("merge not complete")
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestCrossPartitionResultOwnership(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{PartitionInterval: 512, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pts := make([]Point, 40*512)
	for i := range pts {
		pts[i] = Point{"a", int64(i), float64(i%187) / 100}
	}
	if err := db.WriteBatch(pts); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	read := func(lo, hi int) []Sample {
		got, err := db.Query("a", int64(lo), int64(hi))
		if err != nil || len(got) != hi-lo+1 {
			t.Fatalf("range %d..%d: %d %v", lo, hi, len(got), err)
		}
		for j, s := range got {
			if s.Tms != int64(j+lo) || s.V != pts[j+lo].Value {
				t.Fatal(j, lo)
			}
		}
		return got
	}
	one, all := read(512, 1023), read(0, len(pts)-1)
	if err := db.WriteBatch([]Point{{"a", 512, -1}}); err != nil {
		t.Fatal(err)
	}
	pts[512].Value = -1
	for range 3 {
		read(200, 2000)
		read(500, len(pts)-1)
	}
	if one[0].V == -1 || one[0] != all[512] || all[512].V != float64(512%187)/100 {
		t.Fatal("result reused")
	}
}
