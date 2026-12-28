//go:build ignore

package main

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"time"
)

func main() {
	prep()
	runtime.GOMAXPROCS(1)
	fmt.Println("name,round,mode,ns,alloc,bytes")
	var b batch
	var low worker
	low.s.predict = true
	var dst []byte
	var y [limit]uint64
	for _, name := range []string{"field", "bdg", "parking", "room-jitter"} {
		parts := blocks(read(os.Args[1], name, name != "field" && name != "bdg"))
		var encoded [3][][]byte
		var sizes [4]int
		for _, x := range parts {
			dst, _ = low.fast(dst, x, true)
			sizes[0] += len(dst)
			for i := range 3 {
				var v []byte
				if i == 0 {
					v = b.frame2(x, b.group(x))
				} else {
					v = b.flat(x, b.group(x), i == 2)
				}
				must(readPath(v, y[:len(x)]) && slices.Equal(x, y[:len(x)]))
				encoded[i] = append(encoded[i], slices.Clone(v))
				sizes[i+1] += len(v)
			}
		}
		for round := range 4 {
			for j := range 7 {
				m := (j + round*2) % 7
				runtime.GC()
				var a, z runtime.MemStats
				runtime.ReadMemStats(&a)
				n, size, passes := 0, 0, 0
				start := time.Now()
				for passes < 1 || time.Since(start) < 90*time.Millisecond {
					for i, x := range parts {
						n += len(x)
						switch m {
						case 0:
							dst, _ = low.fast(dst, x, true)
							size += len(dst)
						case 1:
							size += len(b.frame2(x, b.group(x)))
						case 2, 3:
							size += len(b.flat(x, b.group(x), m == 3))
						default:
							must(readPath(encoded[m-4][i], y[:len(x)]))
							size += len(encoded[m-4][i])
						}
					}
					passes++
				}
				duration := time.Since(start)
				runtime.ReadMemStats(&z)
				target := m
				if target > 3 {
					target -= 3
				}
				must(size == sizes[target]*passes)
				fmt.Printf("%s,%d,%d,%.3f,%.4f,%d\n", name, round, m, float64(duration.Nanoseconds())/float64(n), float64(z.Mallocs-a.Mallocs)/float64(len(parts)*passes), size/passes)
			}
		}
	}
}
