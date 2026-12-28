//go:build ignore

package main

import (
	"fmt"
	"math"
	"os"
	"slices"
)

func main() {
	fmt.Println("name,id,block,mode,bytes,domain,raw")
	for _, name := range []string{"field", "bdg"} {
		for id, x := range read(os.Args[1], name, false) {
			for j, v := range blocks([][]uint64{x}) {
				if len(v) != 1024 {
					continue
				}
				for m, u := range []uint64{v[512], math.Float64bits(1000000.125), math.Float64bits(1.234567890123456e100)} {
					a := slices.Clone(v)
					a[512] = u
					t := collect(a)
					d, _, _, _ := t.prices(len(a))
					b := writePath(a, t)
					y := make([]uint64, len(a))
					must(readPath(b, y) && slices.Equal(a, y))
					fmt.Printf("%s,%d,%d,%d,%d,%.2f,%d\n", name, id, j, m, len(b), d/8, b[1]^1)
				}
			}
		}
	}
}
