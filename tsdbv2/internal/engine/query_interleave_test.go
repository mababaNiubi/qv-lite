package engine

import (
	"fmt"
	"testing"
)

func TestInterleavedFrameScan(t *testing.T) {
	for _, cache := range []int{-1, 0} {
		for _, mode := range []string{"plain", "options", "window", "aggregate"} {
			t.Run(fmt.Sprintf("%d/%s", cache, mode), func(t *testing.T) {
				db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FrameCacheBytes: cache})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				for value := 1; value <= 2; value++ {
					pts := make([]Point, 1024)
					for i := range pts {
						pts[i] = Point{"s", int64(i), float64(value)}
					}
					if err := db.WriteBatch(pts); err != nil {
						t.Fatal(err)
					}
					if err := db.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				snap := db.acquire()
				defer db.release(snap)
				if len(snap.parts) != 2 {
					t.Fatal(len(snap.parts))
				}
				a, b := snap.parts[0], snap.parts[1]
				if a.seq <= b.seq || a.pid != b.pid {
					t.Fatal("unexpected order")
				}
				sid := db.series.resolve("s").ID
				hits := a.hits(sid, 0, 1023, nil)
				if len(hits) != 2 || hits[0].frame != hits[1].frame {
					t.Fatalf("hits %+v", hits)
				}
				// Separate scratch, no cache warming. Verify the triggering frame layout.
				scratch := new(readBuf)
				x, err := a.frame(0, scratch)
				if err != nil {
					t.Fatal(err)
				}
				original := string(x[hits[1].off:])
				y, err := b.frame(0, scratch)
				if err != nil {
					t.Fatal(err)
				}
				if &x[0] != &y[0] || original == string(x[hits[1].off:]) {
					t.Fatal("fixture did not overwrite group 2")
				}
				check := func(rows []Sample, err error) {
					if err != nil || len(rows) != 1024 {
						t.Fatalf("rows=%d err=%v", len(rows), err)
					}
					wrong := 0
					first := -1
					for i, r := range rows {
						if r.Tms != int64(i) || r.V != 2 {
							wrong++
							if first < 0 {
								first = i
							}
						}
					}
					if wrong > 0 {
						t.Errorf("wrong=%d first=%+v want value 2", wrong, rows[first])
					}
				}
				switch mode {
				case "plain":
					check(db.owner.QueryFloat("points", "s", 0, 1023))
				case "options":
					check(db.owner.QueryFloatWithOptions("points", "s", 0, 1023, QueryOptions{}))
					if cache == 0 {
						t.Log("repeat with warm frames")
						check(db.owner.QueryFloatWithOptions("points", "s", 0, 1023, QueryOptions{}))
					}
				case "window":
					w, err := db.owner.QueryWindow("points", "s", 0, 1023, 512, AggAvg, QueryOptions{})
					if err != nil || len(w) != 2 {
						t.Fatalf("windows=%v err=%v", w, err)
					}
					for i, v := range w {
						f, convErr := v.Value.AsFloat64()
						if convErr != nil || f != 2 || v.Count != 512 || v.Tms != int64(i*512) {
							t.Errorf("bucket %d avg=%v count=%d want 2,512", i, f, v.Count)
						}
					}
				case "aggregate":
					a, ok, err := db.owner.Aggregate("points", "s", 0, 1023, QueryOptions{})
					if err != nil || !ok || a.Count != 1024 || a.Sum != 2048 {
						t.Errorf("count=%d sum=%v want 1024,2048 err=%v", a.Count, a.Sum, err)
					}
				}
			})
		}
	}
}
