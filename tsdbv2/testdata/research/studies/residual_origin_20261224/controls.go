//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand"
	"os"
)

func controls() {
	seeds := []int64{110917, 29033, 74287}
	if os.Args[2] == "rectfinal" || os.Args[2] == "fusefinal" {
		seeds = append(seeds, 671923, 12073, 93852)
	}
	for j, seed := range seeds {
		r := rand.New(rand.NewSource(seed))
		for i := 0; i < 20; i++ {
			levels := 7 + r.Intn(503)
			step := 5 + r.Float64()*8500
			bias := r.Float64()*200 - 100
			jitter := []int{0, 1, 3, 12}[i%4]
			x := make([]uint64, 32771)
			k := 0
			for l := range x {
				if i%3 == 0 {
					k = (k + levels + r.Intn(13) - 6) % levels
				} else if i%3 == 1 || r.Intn(4) == 0 {
					k = r.Intn(levels)
				}
				v := math.Round(bias+float64(k-levels/2)*step) + float64(r.Intn(2*jitter+1)-jitter)
				x[l] = math.Float64bits(v / 10000)
			}
			measure(fmt.Sprintf("generated-%d", j), i, x, "unseen")
		}
	}
}
