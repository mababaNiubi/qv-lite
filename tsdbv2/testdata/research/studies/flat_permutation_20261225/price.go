//go:build ignore

package main

import (
	"fmt"
	"math/bits"
	"math/rand"
	"os"
	"slices"
)

func price(a support, width int) (gain float64, side int) {
	r, k := len(a.order), len(a.ids)
	if k < 4 {
		return
	}
	var left [4]int
	for i, c := range a.freq {
		left[4*i/k] += c
	}
	gain = logs[r]
	for _, v := range left {
		gain -= logs[v]
	}
	for j := 0; j < r; j += width {
		n := min(width, r-j)
		var h [4]int
		for _, v := range a.order[j : j+n] {
			h[v*4/k]++
		}
		gain -= logs[n]
		m := n
		remaining := r - j
		for c, v := range h {
			gain += logs[v]
			remaining -= left[c]
			side += bits.Len(uint(min(m, left[c]) - max(0, m-remaining)))
			left[c] -= v
			m -= v
		}
	}
	return
}
func main() {
	prep()
	fmt.Println("name,n,plain,tree,gain64,side64,gain4,side4")
	for _, name := range []string{"field", "bdg"} {
		rng := rand.New(rand.NewSource(277))
		parts := blocks(read(os.Args[1], name, false))
		for j := range 2 {
			n, tree, side1, side2 := 0, 0, 0, 0
			var plain, g1, g2 float64
			for _, x := range parts {
				if j == 1 {
					rng.Shuffle(len(x), func(i, h int) { x[i], x[h] = x[h], x[i] })
				}
				a := collect(x)
				n += len(x)
				_, _, _, p := a.prices(len(x))
				plain += p
				u, v := price(a, 64)
				g1 += u
				side1 += v
				u, v = price(a, (len(a.order)+3)/4)
				g2 += u
				side2 += v
				var s stream
				a.order = slices.Clone(a.order)
				s.path(&a, len(x))
				tree += s.pos - s.end[2]
			}
			fmt.Printf("%s-%d,%d,%.1f,%d,%.1f,%d,%.1f,%d\n", name, j, n, plain, tree, g1, side1, g2, side2)
		}
	}
}
