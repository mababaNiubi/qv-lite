package engine

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestFleet(t *testing.T) {
	enabled := os.Getenv("GOV") == "on"
	opts := Options{}
	if enabled {
		opts.MaxResidentTables = 8
		opts.StoreFrameCacheBytes = 64 << 10
		opts.StoreMemtableBytes = 32 << 20
	}
	const n = 64
	const rows = 2048
	root := t.TempDir()
	s, err := OpenStore(root, opts)
	checkResource(t, err)
	var ds [4]*Database
	var refs [n]SeriesRef
	api := syscall.NewLazyDLL("kernel32.dll").NewProc("GetProcessHandleCount")
	snapshot := func(phase string) {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		var count uint32
		ok, _, e := api.Call(^uintptr(0), uintptr(unsafe.Pointer(&count)))
		if ok == 0 {
			t.Fatal(e)
		}
		fmt.Printf("%s heap=%d tasks=%d handles=%d %+v\n", phase, m.HeapAlloc, runtime.NumGoroutine(), count, s.Resources())
	}
	snapshot("empty")
	for i := range ds {
		ds[i], err = s.CreateDatabase(fmt.Sprint(i))
		checkResource(t, err)
	}
	start := time.Now()
	for i := 0; i < n; i++ {
		d, name := ds[i%4], fmt.Sprint(i/4)
		checkResource(t, d.CreateFloatTable(name, 0))
		refs[i], err = d.PrepareTag(name, "meter")
		checkResource(t, err)
		batch := make([]RefPoint, rows)
		for j := range batch {
			batch[j] = RefPoint{refs[i], int64(j + 1), math.Sqrt(float64(i*rows + j + 1))}
		}
		checkResource(t, d.WriteFloatBatchRefs(batch))
		checkResource(t, d.Flush(name))
		v, e := d.QueryFloat(name, "meter", 0, rows)
		if e != nil || len(v) != rows || v[0].V != batch[0].Value {
			t.Fatal(i, len(v), e)
		}
	}
	if enabled {
		awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables <= 8 })
	}
	fmt.Println("load_ms", time.Since(start).Milliseconds())
	snapshot("warm")
	start = time.Now()
	for i := 0; i < n; i++ {
		d, name := ds[i%4], fmt.Sprint(i/4)
		checkResource(t, d.WriteFloatRef(refs[i], rows+1, float64(i)))
		v, e := d.QueryFloat(name, "meter", 0, rows+1)
		if e != nil || len(v) != rows+1 || v[rows].V != float64(i) {
			t.Fatal(i, len(v), e)
		}
		for j := 0; j < rows; j++ {
			if v[j].V != math.Sqrt(float64(i*rows+j+1)) {
				t.Fatal(i, j)
			}
		}
	}
	if enabled {
		awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables <= 8 })
	}
	revisit := time.Since(start)
	fmt.Println("revisit_ms", revisit.Milliseconds())
	snapshot("revisit")
	start = time.Now()
	for i := range ds {
		checkResource(t, s.CloseDatabase(fmt.Sprint(i)))
	}
	fmt.Println("revisit_and_drain_ms", (revisit + time.Since(start)).Milliseconds())
	snapshot("released")
	runtime.KeepAlive(refs)
	checkResource(t, s.Close())
}
