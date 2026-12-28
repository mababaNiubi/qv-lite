//go:build ignore

package main

import (
	"fmt"
	"os"
	"runtime"
	"time"
	"unsafe"
)

func main() {
	runtime.GOMAXPROCS(1)
	var w worker
	w.s.predict = true
	fmt.Fprintln(os.Stderr, unsafe.Sizeof(w))
	fmt.Println("round,mode,points,bytes,nspt")
	var parts [][]uint64
	for _, n := range []string{"field", "bdg"} {
		parts = append(parts, blocks(read(os.Args[1], n, os.Args[2] == "benchfull"))...)
	}
	runtime.GC()
	var b []byte
	for r := 0; r < 4; r++ {
		for j := 0; j < 2; j++ {
			mode := (r + j) % 2
			t := time.Now()
			points, size := 0, 0
			for pass := 0; pass == 0 || time.Since(t) < 350*time.Millisecond; pass++ {
				for _, x := range parts {
					var c cost
					if mode == 1 {
						b, c = w.fast(b, x, true)
					} else {
						b, c = w.s.encode(b, x, true)
					}
					_ = c
					points += len(x)
					size += len(b)
				}
			}
			fmt.Printf("%d,%d,%d,%d,%.4f\n", r, mode, points, size, float64(time.Since(t).Nanoseconds())/float64(points))
		}
	}
}
