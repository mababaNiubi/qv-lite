//go:build ignore

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"time"
)

func main() {
	runtime.GOMAXPROCS(1)
	fmt.Println("name,n,collect_nspt,frame_nspt,alloc_blocks,alloc_bytes")
	var all [][]uint64
	for _, name := range []string{"field", "bdg"} {
		parts := blocks(read(os.Args[1], name, false))
		all = append(all, parts...)
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		var a, b time.Duration
		n := 0
		for range 3 {
			for _, v := range parts {
				start := time.Now()
				s := collect(v)
				a += time.Since(start)
				start = time.Now()
				writePath(v, s)
				b += time.Since(start)
				n += len(v)
			}
		}
		runtime.ReadMemStats(&after)
		fmt.Printf("%s,%d,%.2f,%.2f,%.2f,%d\n", name, n, float64(a)/float64(n), float64(b)/float64(n), float64(after.Mallocs-before.Mallocs)/float64(len(parts)*3), (after.TotalAlloc-before.TotalAlloc)/uint64(len(parts)*3))
	}
	f, e := os.Create(filepath.Join(os.Args[3], "cpu"))
	must(e == nil && pprof.StartCPUProfile(f) == nil)
	for t := time.Now(); time.Since(t) < 3*time.Second; {
		for _, v := range all {
			writePath(v, collect(v))
		}
	}
	pprof.StopCPUProfile()
	f.Close()
}
