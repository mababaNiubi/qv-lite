package engine

import (
	"fmt"
	"math"
	"slices"
	"testing"
	"time"
)

var studyRuns, studySingles, studyMerged, studyCopied int64

func TestStudySeal(t *testing.T) {
	for _, sh := range []benchShape{
		{"million", 1000000, 4, true, false, time.Second},
		{"revisit", 400000, 10, true, false, time.Second},
		{"medium", 100000, 20, false, true, time.Second},
		{"hot", 1000, 1000, false, false, time.Second},
		{"new", 1000000, 1, false, false, time.Second},
	} {
		t.Run(sh.name, func(t *testing.T) {
			pts := sh.points()
			for i := range pts {
				pts[i].Timestamp -= testBase - 1
			}
			studyRuns, studySingles, studyMerged, studyCopied = 0, 0, 0, 0
			opts := Options{WriteBufferBytes: 128 << 20}
			dir := t.TempDir()
			db, err := openTestTable(dir, opts)
			check := func(e error) {
				if e != nil {
					t.Fatal(e)
				}
			}
			check(err)
			start := time.Now()
			for j := 0; j < len(pts); j += 2000 {
				check(db.WriteBatch(pts[j : j+2000]))
			}
			check(db.waitIngest())
			pub := time.Since(start)
			check(db.Flush())
			flush := time.Since(start)
			db.merge.mu.Lock()
			for db.merge.err == nil && (db.merge.running || len(db.merge.pending) > 0) {
				db.merge.cond.Wait()
			}
			db.merge.mu.Unlock()
			check(db.mergeErr())
			elapsed := time.Since(start)
			st := db.Stats()
			parts := db.PartCount()
			mem := db.WriteBufferStats()
			if mem.Peak > mem.Limit || st.Seals.Rows != uint64(len(pts)) {
				t.Fatal(mem, st)
			}
			check(db.Close())
			db, err = openTestTable(dir, opts)
			check(err)
			var read []int64
			for pass := 0; pass < 2; pass++ {
				lat := make([]int64, 512)
				for k := range lat {
					i := int(uint64(k) * 2654435761 % uint64(sh.series))
					q := monotonicNanos()
					got, e := db.Query(pts[i].Tag, 0, math.MaxInt64)
					lat[k] = sinceNanos(q).Microseconds()
					check(e)
					if len(got) != sh.rows {
						t.Fatal(i, len(got))
					}
					for j, v := range got {
						p := pts[j*sh.series+i]
						if v.Tms != p.Timestamp || math.Float64bits(v.V) != math.Float64bits(p.Value) {
							t.Fatal(i, j)
						}
					}
				}
				slices.Sort(lat)
				read = append(read, lat[256], lat[506])
			}
			check(db.Close())
			fmt.Printf("RESULT %s %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d\n", sh.name, st.Commits, st.PartsWritten, parts, st.Merges, studyMerged-studyCopied, studyRuns, studySingles, st.Seals.PeakCapacityBytes, mem.Peak, st.Seals.MemoryPressure, st.Seals.SeriesSlots, pub.Milliseconds(), flush.Milliseconds(), elapsed.Milliseconds(), read[0], read[1], read[2], read[3], st.Seals.Size)
		})
	}
}
