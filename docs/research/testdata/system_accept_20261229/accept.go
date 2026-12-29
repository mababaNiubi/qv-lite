package engine

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestSystemAcceptance(t *testing.T) {
	check := func(e error) {
		if e != nil {
			panic(e)
		}
	}
	mode := os.Getenv("CASE")
	n, secs, rate, dbs, cold := 1000, 120, 2000000, 1, 0
	opts := Options{WriteBufferBytes: 128 << 20, Sync: Synced}
	switch mode {
	case "high":
		n, secs, rate = 1000000, 20, 400000
	case "mix":
		secs, rate, dbs, cold = 40, 400000, 3, 12
		opts.MaxResidentTables = 8
		opts.StoreMemtableBytes = 64 << 20
		opts.StoreFrameCacheBytes = 8 << 20
	case "noise":
		secs = 60
	case "over":
		secs, rate = 60, 6000000
	case "long":
	default:
		t.Fatal(mode)
	}
	dir := t.TempDir()
	s, e := OpenStore(dir, opts)
	check(e)
	ds := make([]*Database, dbs)
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("plant/sensor/%08d", i)
	}
	for i := range ds {
		d, e := s.CreateDatabase(fmt.Sprint(i))
		check(e)
		ds[i] = d
		for j := 0; j <= cold; j++ {
			check(d.CreateFloatTable(fmt.Sprint(j), 0))
		}
	}
	value := func(i, j int) float64 { return float64((uint64(i)*7919+uint64(j)*12347)%1000003) / 100 }
	if mode == "over" || mode == "noise" {
		value = func(i, j int) float64 {
			x := (uint64(j)*uint64(n) + uint64(i) + 1) * 0x9e3779b97f4a7c15
			x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
			x = (x ^ (x >> 27)) * 0x94d049bb133111eb
			return math.Float64frombits(0x3ff0000000000000 | ((x ^ (x >> 31)) & ((1 << 52) - 1)))
		}
	}
	apiH := syscall.NewLazyDLL("kernel32.dll").NewProc("GetProcessHandleCount")
	var done atomic.Int64
	start := time.Now()
	cpu := cpuNanos()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	sample := func() {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		var h uint32
		ok, _, err := apiH.Call(^uintptr(0), uintptr(unsafe.Pointer(&h)))
		if ok == 0 {
			panic(err)
		}
		if mode == "over" || mode == "noise" {
			var wal, tmp, archive int64
			check(filepath.Walk(dir, func(path string, info os.FileInfo, e error) error {
				if os.IsNotExist(e) {
					return nil
				}
				if e != nil {
					return e
				}
				switch filepath.Ext(path) {
				case ".wal":
					wal += info.Size()
				case ".tmp":
					tmp += info.Size()
				case ".qvp":
					archive += info.Size()
				}
				return nil
			}))
			fmt.Println("files", ms(), wal, tmp, archive)
		}
		st, e := ds[0].Stats("0")
		check(e)
		w := st.Write
		parts, e := ds[0].PartCount("0")
		check(e)
		fmt.Println("T", ms(), done.Load(), (cpuNanos()-cpu)/1e6, m.HeapAlloc, m.HeapInuse, runtime.NumGoroutine(), h, w.UnpublishedRows, w.UncommittedRows, w.WALRetainedBytes, parts, st.Commits, st.Merges, w.MergeReencodedRows, s.Resources())
	}
	var writers, readers sync.WaitGroup
	for idx, d := range ds {
		for l := 0; l < 2; l++ {
			writers.Add(1)
			go func() {
				defer writers.Done()
				b := make([]Point, 2000)
				for k := l; k < rate*secs/len(b); k += 2 {
					if k/2%(rate/50/4000) == 0 {
						time.Sleep(time.Until(start.Add(time.Duration(k/2/(rate/50/4000)) * 20 * time.Millisecond)))
					}
					for j := range b {
						x := k/2*len(b) + j
						i := l*n/2 + x%(n/2)
						r := x / (n / 2)
						b[j] = Point{names[i], int64(i+r)*1000000 + 1, value(i, r)}
					}
					check(d.WriteFloatBatch("0", b))
					done.Add(int64(len(b)))
				}
			}()
		}
		readers.Add(1)
		go func() {
			defer readers.Done()
			var service, lat []int64
			for j := 1; j <= secs*50; j++ {
				due := start.Add(time.Duration(j) * 20 * time.Millisecond)
				time.Sleep(time.Until(due))
				i := j * 733 % n
				begin := time.Now()
				var stamp int64
				if mode == "over" || mode == "noise" {
					stamp = monotonicNanos()
				}
				v, ok, e := d.QueryLatestFloat("0", names[i])
				check(e)
				if ok {
					r := int((v.Tms-1)/1000000) - i
					if v.V != value(i, r) {
						panic("latest")
					}
					a, e := d.QueryFloat("0", names[i], max(1, v.Tms-63000000), v.Tms)
					check(e)
					if len(a) != min(64, r+1) {
						panic(fmt.Sprint("window ", len(a), " ", r))
					}
					for z, p := range a {
						if p.V != value(i, r-len(a)+1+z) {
							panic("wrong window")
						}
					}
				}
				elapsed := time.Since(begin).Microseconds()
				if stamp != 0 {
					elapsed = (monotonicNanos() - stamp) / 1000
				}
				service = append(service, elapsed)
				lat = append(lat, time.Since(due).Microseconds())
			}
			slices.Sort(service)
			slices.Sort(lat)
			fmt.Println("Q", idx, len(lat), service[len(lat)/2], service[len(lat)*99/100], lat[len(lat)*99/100], lat[len(lat)-1])
		}()
		if cold > 0 {
			writers.Add(1)
			go func() {
				defer writers.Done()
				for j := 0; j < secs*10; j++ {
					time.Sleep(time.Until(start.Add(time.Duration(j) * 100 * time.Millisecond)))
					name := fmt.Sprint(j%cold + 1)
					check(d.WriteFloatBatch(name, []Point{{"meter", int64(j + 1), float64(j)}}))
					v, e := d.QueryFloat(name, "meter", 0, math.MaxInt64)
					check(e)
					if len(v) != j/cold+1 {
						panic("cold")
					}
				}
			}()
		}
	}
	for j := 1; j <= secs; j++ {
		time.Sleep(time.Until(start.Add(time.Duration(j) * time.Second)))
		sample()
	}
	writers.Wait()
	fmt.Println("accepted", ms())
	readers.Wait()
	for _, d := range ds {
		check(d.Sync())
		for j := 0; j <= cold; j++ {
			name := fmt.Sprint(j)
			tb, e := d.resolveExistingTable(name)
			check(e)
			check(tb.Flush())
			waitAsyncMerges(t, tb, 2*time.Minute)
			tb.unpin()
		}
	}
	if cold > 0 {
		awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables <= 8 })
	}
	sample()
	fmt.Println("drain", ms())
	if s.Resources().EvictionErrors != 0 {
		t.Fatal(s.Resources())
	}
	check(s.Close())
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	fmt.Println("closed", m.HeapAlloc, runtime.NumGoroutine(), s.Resources())
	s, e = OpenStore(dir, opts)
	check(e)
	var rows int64
	for idx := range ds {
		d, e := s.Database(fmt.Sprint(idx))
		check(e)
		for i, name := range names {
			a, e := d.QueryFloat("0", name, 0, math.MaxInt64)
			check(e)
			if len(a) != rate*secs/n {
				t.Fatal(i, len(a))
			}
			for j, p := range a {
				if p.Tms != int64(i+j)*1000000+1 || math.Float64bits(p.V) != math.Float64bits(value(i, j)) {
					t.Fatal(i, j)
				}
			}
			rows += int64(len(a))
		}
		for j := 1; j <= cold; j++ {
			a, e := d.QueryFloat(fmt.Sprint(j), "meter", 0, math.MaxInt64)
			check(e)
			if len(a) != (secs*10-j)/cold+1 {
				t.Fatal(j, len(a))
			}
			for k, p := range a {
				if p.Tms != int64(k*cold+j) || p.V != float64(k*cold+j-1) {
					t.Fatal(j, k)
				}
			}
			rows += int64(len(a))
		}
	}
	check(s.Close())
	var length, alloc, wal int64
	api := syscall.NewLazyDLL("kernel32.dll").NewProc("GetFileInformationByHandleEx")
	check(filepath.Walk(dir, func(path string, info os.FileInfo, e error) error {
		check(e)
		if info.IsDir() {
			return nil
		}
		if filepath.Ext(path) == ".wal" {
			wal += info.Size()
			return nil
		}
		length += info.Size()
		f, e := os.Open(path)
		check(e)
		var b [4]int64
		r, _, e := api.Call(f.Fd(), 1, uintptr(unsafe.Pointer(&b)), 32)
		if r == 0 {
			panic(e)
		}
		alloc += b[0]
		return f.Close()
	}))
	fmt.Println("S", length, alloc, wal, rows, ms())
}
