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
	runtime.GOMAXPROCS(1)
	for i := range book {
		for _, q := range []int{0, 1, units - 1} {
			for f := range 4 {
				id := uint64((q*len(book)+i)*4 + f)
				must(invert(remap(id)) == id)
			}
		}
	}
	fmt.Println("name,round,mode,nspt,bytes")
	for _, name := range []string{"field", "bdg"} {
		parts := blocks(read(os.Args[1], name, false))
		sizes := make([][4]int, len(parts))
		for i, x := range parts {
			for m := range 4 {
				e := stream{plainSet: m&1 == 0, plainOrder: m&2 == 0}
				b := e.write(x, collect(x))
				d := stream{plainSet: e.plainSet, plainOrder: e.plainOrder}
				y := make([]uint64, len(x))
				must(d.read(b, y) && slices.Equal(y, x))
				sizes[i][m] = len(b)
			}
		}
		for round := range 4 {
			for j := range 4 {
				m := (round + j) % 4
				n, c := 0, 0
				start := time.Now()
				for i, x := range parts {
					e := stream{plainSet: m&1 == 0, plainOrder: m&2 == 0}
					b := e.write(x, collect(x))
					must(len(b) == sizes[i][m])
					c += len(b)
					n += len(x)
				}
				fmt.Printf("%s,%d,%d,%.2f,%d\n", name, round, m, float64(time.Since(start).Nanoseconds())/float64(n), c)
			}
		}
	}
}
