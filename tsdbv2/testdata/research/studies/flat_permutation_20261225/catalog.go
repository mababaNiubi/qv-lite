//go:build ignore

package main

import (
	"math"

	"slices"
)

type frac struct{ a, b int }

var book []frac

func catalogGCD(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
func init() {
	defer buildOrd()
	for d := 1; d <= 10000; d++ {
		if d > 64 && d != 100 && d != 1000 && d != 10000 {
			continue
		}
		for p := 0; p < d; p++ {
			if catalogGCD(p, d) == 1 {
				book = append(book, frac{p, d})
			}
		}
	}
	// Add non-repeated reduced decimal fractions whose reduced denominator was not enumerated.
	for d := 65; d < 10000; d++ {
		if 10000%d != 0 || d == 100 || d == 1000 {
			continue
		}
		for p := 1; p < d; p++ {
			if catalogGCD(p, d) == 1 {
				book = append(book, frac{p, d})
			}
		}
	}
	slices.SortFunc(book, func(a, b frac) int { return a.a*b.b - b.a*a.b })
}
func value(id uint64) uint64 {
	j := int(id >> 2)
	f := book[j%len(book)]
	x := float64((j/len(book))*f.b+f.a) / float64(f.b)
	if id&2 != 0 {
		x = float64(float32(x))
	}
	if id&1 != 0 {
		x = -x
	}
	return math.Float64bits(x)
}
func rank(w uint64) uint64 {
	x := math.Abs(math.Float64frombits(w))
	if !(x < 1<<24) {
		return ^uint64(0)
	}
	j := int(x)
	r := x - float64(j)
	i, _ := slices.BinarySearchFunc(book, r, func(f frac, r float64) int {
		if float64(f.a)/float64(f.b) < r {
			return -1
		}
		return 1
	})
	for _, k := range []int{i, i - 1} {
		if j == 0 && k < 0 {
			continue
		}
		u := uint64(j*len(book)+k)*4 + w>>63
		if value(u) == w {
			return u
		}
		if value(u+2) == w {
			return u + 2
		}
	}
	return ^uint64(0)
}
