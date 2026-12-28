//go:build ignore

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"time"
	"unsafe"
)

func main() {
	prep()
	runtime.GOMAXPROCS(1)
	var b batch
	var w worker
	w.s.predict = true
	var out []byte
	fmt.Fprintln(os.Stderr, "batch", unsafe.Sizeof(b))
	fmt.Println("name,round,mode,n,nspt,allocations,allocBytes,bytes")
	var all [][]uint64
	for _, name := range []string{"field", "bdg", "parking", "room-jitter"} {
		parts := blocks(read(os.Args[1], name, name != "field" && name != "bdg"))
		if name == "field" || name == "bdg" {
			all = append(all, parts...)
		}
		var sum int
		for _, x := range parts {
			v := writePath(x, collect(x))
			u := b.frame(x, b.group(x), nil)
			must(slices.Equal(v, u))
			sum += len(v)
			out, _ = w.fast(out, x, true)
		}
		for round := range 3 {
			for j := range 3 {
				m := (round + j) % 3
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				n, size, passes := 0, 0, 0
				start := time.Now()
				for passes < 1 || time.Since(start) < 120*time.Millisecond {
					for _, x := range parts {
						n += len(x)
						switch m {
						case 0:
							out, _ = w.fast(out, x, true)
							size += len(out)
						case 1:
							size += len(writePath(x, collect(x)))
						case 2:
							size += len(b.frame(x, b.group(x), nil))
						}
					}
					passes++
				}
				elapsed := time.Since(start)
				runtime.ReadMemStats(&after)
				if m > 0 {
					must(size == sum*passes)
				}
				cnt := float64(len(parts) * passes)
				fmt.Printf("%s,%d,%d,%d,%.3f,%.5f,%.2f,%d\n", name, round, m, n, float64(elapsed.Nanoseconds())/float64(n), float64(after.Mallocs-before.Mallocs)/cnt, float64(after.TotalAlloc-before.TotalAlloc)/cnt, size/passes)
			}
		}
	}
	f, e := os.Create(filepath.Join(os.Args[3], "cpu"))
	must(e == nil && pprof.StartCPUProfile(f) == nil)
	for t := time.Now(); time.Since(t) < 3*time.Second; {
		for _, v := range all {
			b.frame(v, b.group(v), nil)
		}
	}
	pprof.StopCPUProfile()
	f.Close()
}
