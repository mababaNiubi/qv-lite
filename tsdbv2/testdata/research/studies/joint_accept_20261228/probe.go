package engine

import (
	"fmt"
	"math"
	"runtime"

	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

var studyMerge, studyWait int64
var studyDisk, studyRaw int64
var studyRuns, studySingle, studyRows, studyCopy int64

func TestJoint(t *testing.T) {
	for _, sh := range []benchShape{
		{"sustain", 1000, 18000, false, true, time.Millisecond},
		{"million", 1000000, 4, true, false, time.Second},
		{"revisit", 400000, 10, true, false, time.Second},
		{"medium", 100000, 20, false, true, time.Second},
		{"mixed", 100000, 20, false, true, time.Second},
		{"control", 1000, 1000, false, true, time.Millisecond},
		{"hot", 1000, 4000, false, true, time.Millisecond},
		{"parallel", 1000, 4000, false, true, time.Millisecond},
		{"new", 1000000, 1, false, false, time.Second},
	} {
		t.Run(sh.name, func(t *testing.T) {
			pts := sh.points()

			mixed := sh.name == "mixed"
			for i := range pts {
				pts[i].Timestamp -= testBase - 1
			}
			if mixed {
				base := pts
				pts = make([]Point, 0, 2*len(base))
				for i, p := range base {
					pts = append(pts, p, Point{"H" + base[i%1000].Tag, int64(i + 1), p.Value})
				}
			}
			studyRuns, studySingle, studyRows, studyCopy, studyMerge = 0, 0, 0, 0, 0
			batch := 2000
			fixed := os.Getenv("FIXED") != ""
			opts := Options{WriteBufferBytes: 128 << 20}
			if os.Getenv("ONE") != "" {
				opts.MemtableBytes = 1 << 30
			}
			dir := t.TempDir()
			db, err := openTestTable(dir, opts)
			check := func(e error) {
				if e != nil {
					t.Fatal(e)
				}
			}
			check(err)

			runtime.GC()
			var pre, post runtime.MemStats
			runtime.ReadMemStats(&pre)
			cpu := cpuNanos()
			type sample struct{ total, wait int64 }
			log := make([]sample, 0, 65536)
			done := make(chan struct{})
			stop := make(chan struct{})
			start := time.Now()
			check(db.WriteBatch(pts[:batch]))
			check(db.waitIngest())
			go func() {
				defer close(done)
				if sh.name != "parallel" && !mixed && sh.name != "revisit" {
					return
				}
				for k := 0; ; k++ {
					select {
					case <-stop:
						return
					default:
					}
					tag := pts[k*733%1000].Tag
					if mixed {
						tag = pts[2*(k*733%1000)+1].Tag
					}
					q := monotonicNanos()
					_, e := db.Query(tag, 0, math.MaxInt64)
					if e != nil {
						t.Error(e)
						return
					}
					log = append(log, sample{monotonicNanos() - q, studyWait})
				}
			}()
			for j := batch; j < len(pts); j += batch {
				check(db.WriteBatch(pts[j : j+batch]))
				if fixed && (j+batch)%2000000 == 0 && j+batch < len(pts) {
					check(db.Flush())
				}
			}
			check(db.waitIngest())
			pub := time.Since(start)
			close(stop)
			<-done
			check(db.Flush())
			flush := time.Since(start)
			db.merge.mu.Lock()
			for db.merge.err == nil && (db.merge.running || len(db.merge.pending) > 0) {
				db.merge.cond.Wait()
			}
			db.merge.mu.Unlock()
			check(db.mergeErr())
			elapsed := time.Since(start)
			cpu = cpuNanos() - cpu
			runtime.ReadMemStats(&post)
			fmt.Println("COST", sh.name, cpu/1e6, studyMerge/1e6, post.TotalAlloc-pre.TotalAlloc, post.NumGC-pre.NumGC, (post.PauseTotalNs-pre.PauseTotalNs)/1000)
			if len(log) > 0 {
				slices.SortFunc(log, func(a, b sample) int { return int(a.total - b.total) })
				var w, z int64
				for _, v := range log[len(log)*99/100:] {
					w += v.wait
					z += v.total
				}
				fmt.Println("LIVE", sh.name, len(log), log[len(log)/2].total/1000, log[len(log)*99/100].total/1000, w*100/z)
			}
			st := db.Stats()
			parts := db.PartCount()
			mem := db.WriteBufferStats()
			if mem.Peak > mem.Limit || st.Seals.Rows != uint64(len(pts)) {
				t.Fatal(mem, st)
			}
			check(db.Close())
			db, err = openTestTable(dir, opts)
			check(err)
			studyDisk, studyRaw = 0, 0
			var read []int64
			for pass := 0; pass < 2; pass++ {
				count := 512
				lat := make([]int64, count)
				for k := range lat {
					i := int(uint64(k) * 2654435761 % uint64(sh.series))
					stride, rows := sh.series, sh.rows
					if mixed {
						i *= 2
						stride *= 2
						if k%2 == 0 {
							i = 2*(k%1000) + 1
							stride = 2000
							rows = 2000
						}
					}
					q := monotonicNanos()
					got, e := db.Query(pts[i].Tag, 0, math.MaxInt64)
					lat[k] = sinceNanos(q).Microseconds()
					check(e)
					if len(got) != rows {
						t.Fatal(i, len(got))
					}
					for j, v := range got {
						p := pts[j*stride+i]
						if v.Tms != p.Timestamp || math.Float64bits(v.V) != math.Float64bits(p.Value) {
							t.Fatal(i, j)
						}
					}
				}
				if pass == 0 {
					fmt.Printf("READ %s %d %d\n", sh.name, studyDisk, studyRaw)
				}
				slices.Sort(lat)
				read = append(read, lat[count/2], lat[count*99/100])
			}
			check(db.Close())
			var length, allocated, wal int64
			api := syscall.NewLazyDLL("kernel32.dll").NewProc("GetFileInformationByHandleEx")
			check(filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
				if err != nil || info.IsDir() {
					return err
				}
				if filepath.Ext(path) == ".wal" {
					wal += info.Size()
					return nil
				}
				f, err := os.Open(path)
				if err != nil {
					return err
				}
				defer f.Close()
				var stat [3]int64
				ok, _, err := api.Call(f.Fd(), 1, uintptr(unsafe.Pointer(&stat[0])), 24)
				if ok == 0 {
					return err
				}
				length += info.Size()
				allocated += stat[0]
				return nil
			}))
			fmt.Printf("SIZE %s %d %d %d %d\n", sh.name, length, allocated, wal, len(pts))
			fmt.Printf("RESULT %s %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d\n", sh.name, st.Commits, st.PartsWritten, parts, st.Merges, studyRows-studyCopy, studyRuns, studySingle, st.Seals.PeakCapacityBytes, mem.Peak, st.Seals.MemoryPressure, st.Seals.SeriesSlots, pub.Milliseconds(), flush.Milliseconds(), elapsed.Milliseconds(), read[0], read[1], read[2], read[3], st.Seals.Size)
		})
	}
}
