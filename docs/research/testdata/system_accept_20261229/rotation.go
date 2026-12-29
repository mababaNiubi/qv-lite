package engine

import (
	"fmt"
	"runtime"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestRotation(t *testing.T) {
	api := syscall.NewLazyDLL("kernel32.dll").NewProc("GetProcessHandleCount")
	s, e := OpenStore(t.TempDir(), Options{MaxResidentTables: 8, StoreFrameCacheBytes: 8 << 20})
	checkResource(t, e)
	show := func(round int) {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		var n uint32
		ok, _, e := api.Call(^uintptr(0), uintptr(unsafe.Pointer(&n)))
		if ok == 0 {
			t.Fatal(e)
		}
		fmt.Println(round, n, m.HeapAlloc, runtime.NumGoroutine(), s.Resources())
	}
	show(-1)
	var ds [3]*Database
	for i := range ds {
		d, e := s.CreateDatabase(fmt.Sprint(i))
		checkResource(t, e)
		ds[i] = d
		for j := 0; j < 13; j++ {
			name := fmt.Sprint(j)
			checkResource(t, d.CreateFloatTable(name, 0))
			checkResource(t, d.WriteFloat(name, "x", 1, float64(i*13+j)))
			checkResource(t, d.Flush(name))
		}
	}
	for k := 0; k <= 100; k++ {
		for j := 0; j < 13; j++ {
			for i, d := range ds {
				a, e := d.QueryFloat(fmt.Sprint(j), "x", 0, 1)
				checkResource(t, e)
				if len(a) != 1 || a[0].V != float64(i*13+j) {
					t.Fatal(i, j, a)
				}
			}
		}
		awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables <= 8 && r.ClosingTables == 0 })
		if k%10 == 0 {
			show(k)
		}
	}
	checkResource(t, s.Close())
	time.Sleep(20 * time.Millisecond)
	show(101)
}
