package engine

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

var studyRead, studyInflate int64
var studyRuns, studySingles, studyMerged, studyCopied int64

func TestStudySeal(t *testing.T) {
	for _, sh := range []benchShape{
		{"million", 1000000, 4, true, false, time.Second},
		{"revisit", 400000, 10, true, false, time.Second},
		{"medium", 100000, 20, false, true, time.Second},
		{"pair", 100000, 2, true, false, time.Second},
		{"noise", 100000, 2, false, false, time.Second},
		{"jitter", 100000, 2, false, false, time.Second},
		{"hourly", 1474, 168, true, false, time.Hour},
		{"hot", 1000, 1000, false, false, time.Second},
		{"new", 1000000, 1, false, false, time.Second},
	} {
		t.Run(sh.name, func(t *testing.T) {
			pts := sh.points()
			rng := rand.New(rand.NewPCG(12, 73))
			for i := range pts {
				if sh.name == "jitter" {
					pts[i].Timestamp += int64(rng.Uint64() % 1000000)
					pts[i].Value = math.Float64frombits(rng.Uint64())
				}
				if sh.name == "noise" {
					pts[i].Value = math.Float64frombits(rng.Uint64())
				}
				pts[i].Timestamp -= testBase - 1
			}
			batch := 2000
			if sh.name == "hourly" {
				batch = sh.series
				data, err := os.ReadFile(os.Getenv("QV_PANEL"))
				if err != nil {
					t.Fatal(err)
				}
				le := binary.LittleEndian
				if string(data[:4]) != "PAN1" || int(le.Uint32(data[4:])) != sh.series || int(le.Uint64(data[8:])) != len(pts) {
					t.Fatal("panel")
				}
				data = data[16:]
				for j := 0; j < sh.series; j++ {
					n := int(le.Uint16(data))
					pts[j].Tag = string(data[2 : 2+n])
					data = data[2+n:]
				}
				for i := range pts {
					id := int(le.Uint32(data[8:]))
					if id != i%batch {
						t.Fatal(id)
					}
					pts[i] = Point{pts[id].Tag, int64(le.Uint64(data)), math.Float64frombits(le.Uint64(data[12:]))}
					data = data[20:]
				}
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
			for j := 0; j < len(pts); j += batch {
				check(db.WriteBatch(pts[j : j+batch]))
				if sh.name == "hourly" {
					check(db.Flush())
				}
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
			studyRead, studyInflate = 0, 0
			var read []int64
			for pass := 0; pass < 2; pass++ {
				count := 512
				if sh.name == "hourly" {
					count = sh.series
				}
				lat := make([]int64, count)
				for k := range lat {
					i := int(uint64(k) * 2654435761 % uint64(sh.series))
					if sh.name == "hourly" {
						i = k
					}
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
				if pass == 0 {
					fmt.Printf("READ %s %d %d\n", sh.name, studyRead, studyInflate)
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
			fmt.Printf("RESULT %s %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d %d\n", sh.name, st.Commits, st.PartsWritten, parts, st.Merges, studyMerged-studyCopied, studyRuns, studySingles, st.Seals.PeakCapacityBytes, mem.Peak, st.Seals.MemoryPressure, st.Seals.SeriesSlots, pub.Milliseconds(), flush.Milliseconds(), elapsed.Milliseconds(), read[0], read[1], read[2], read[3], st.Seals.Size)
		})
	}
}

// Measure merge CPU separately from registration and concurrent ingestion.
func TestShortMergeCPU(t *testing.T) {
	for _, fan := range []int{2, 8} {
		db := budgetTestDB(t, Options{})
		pts := benchShape{"merge", 60000, fan, true, false, time.Second}.points()
		for j := 0; j < fan; j++ {
			for i := j * 60000; i < (j+1)*60000; i++ {
				pts[i].Timestamp = int64(j + 1)
			}
			if err := db.WriteBatch(pts[j*60000 : (j+1)*60000]); err != nil {
				t.Fatal(err)
			}
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			if j == 0 {
				db.merge.mu.Lock()
				db.merge.closing = true
				db.merge.cond.Broadcast()
				db.merge.mu.Unlock()
			}
		}
		snap := db.acquire()
		if len(snap.parts) != fan {
			t.Fatal(len(snap.parts))
		}
		start := monotonicNanos()
		cpu := cpuNanos()
		var written int64
		for repeat := 0; repeat < 3; repeat++ {
			p, n, err := db.mergeParts(0, snap.parts, 0)
			if err != nil || p.rows != uint64(len(pts)) {
				t.Fatal(err)
			}
			written = n
			if err = p.remove(); err != nil {
				t.Fatal(err)
			}
		}
		used := cpuNanos() - cpu
		fmt.Printf("MERGE %d %d %d %d %d\n", fan, len(pts)*3, used, sinceNanos(start).Milliseconds(), written)
		db.release(snap)
	}
}
