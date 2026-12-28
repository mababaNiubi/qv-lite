//go:build ignore

package main

import (
	"fmt"
	"math"
	"slices"
)

func main() {
	var w worker
	w.s.predict = true
	var y [1024]uint64
	var b []byte
	fmt.Println("stride,n,tried,selected")
	for _, stride := range []int{1, 7, 53, -29} {
		for _, n := range []int{512, 768, 1024} {
			x := make([]uint64, n)
			for i := range x {
				x[i] = math.Float64bits(float64(stride*(i-500)) / 10000)
			}
			w.tried = false
			b, _ = w.fast(b, x, true)
			must(restoreBlock(b, y[:n]) && slices.Equal(x, y[:n]))
			fmt.Printf("%d,%d,%t,%t\n", stride, n, w.tried, b[1]&stepFlag != 0)
			if w.tried {
				panic("constant unit steps misread as probe interval")
			}
		}
	}
}
