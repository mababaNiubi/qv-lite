//go:build ignore

package main

import (
	"math"
	"math/bits"
	"slices"
)

var toOrd, fromOrd []uint64

const units = 1 << 24
const split = units * 10000

func buildOrd() {
	toOrd = make([]uint64, len(book))
	fromOrd = make([]uint64, len(book))
	extra := 10000
	for i, f := range book {
		j := extra
		if 10000%f.b == 0 {
			j = f.a * (10000 / f.b)
		} else {
			extra++
		}
		toOrd[i] = uint64(j)
		fromOrd[j] = uint64(i)
	}
	must(extra == len(book))
}
func remap(u uint64) uint64 {
	t := u >> 2
	q := t / uint64(len(book))
	v := toOrd[t%uint64(len(book))]
	if v < 10000 {
		return (q*10000+v)*4 + u%4
	}
	return (split+q*uint64(len(book)-10000)+v-10000)*4 + u%4
}
func invert(u uint64) uint64 {
	t := u >> 2
	must(t < units*uint64(len(book)))
	q, v := t/10000, t%10000
	if t >= split {
		t -= split
		q, v = t/uint64(len(book)-10000), 10000+t%uint64(len(book)-10000)
	}
	return (q*uint64(len(book))+fromOrd[v])*4 + u%4
}

var moduli = [...]uint64{4, 40, 400, 4000, 40000}

func cover(x []uint64) (best int, classes []uint64, labels []uint64) {
	u := make([]uint64, len(x))
	for i, v := range x {
		u[i] = remap(v)
	}
	slices.Sort(u)
	var seen [625]uint64
	var list [32]uint64
	price := math.Inf(1)
	for j, m := range moduli {
		clear(seen[:(m+63)/64])
		k := 0
		for _, a := range u {
			t := a % m
			bit := uint64(1) << (t % 64)
			if seen[t/64]&bit == 0 {
				if k == 32 {
					k++
					break
				}
				seen[t/64] |= bit
				list[k] = t
				k++
			}
		}
		if k > 32 {
			continue
		}
		// Estimate the cost change using the reduction in domain and the cover cost.
		h := float64(k)
		v := float64(len(x)-2)*math.Log2(h/float64(m)) + h*math.Log2(float64(m)) - logs[k]
		if v < price {
			best = j
			price = v
			classes = append(classes[:0], list[:k]...)
		}
	}
	slices.Sort(classes)
	m := moduli[best]
	for i, v := range u {
		j, _ := slices.BinarySearch(classes, v%m)
		u[i] = v/m*uint64(len(classes)) + uint64(j)
	}
	return best, classes, u
}
func (s *stream) members(x []uint64) {
	if len(x) < 8 || s.plainSet {
		s.domain(x, 40)
		return
	}
	var j int
	var a, u []uint64
	use := false
	if !s.reading {
		j, a, u = cover(x)
		old, new := stream{countOnly: true}, stream{countOnly: true}
		old.domain(x, 40)
		new.subset(a, 0, moduli[j])
		new.domain(u, 40)
		s.before += old.pos
		use = new.pos+8 < old.pos
	}
	start := s.pos
	if s.word(flag(use), 1) == 0 {
		s.domain(x, 40)
	} else {
		s.uses++
		j = int(s.pick(uint64(j), 5))
		m := moduli[j]
		k := int(s.word(uint64(len(a)-1), 5)) + 1
		if s.reading {
			a = make([]uint64, k)
			u = make([]uint64, len(x))
		}
		s.subset(a, 0, m)
		s.domain(u, 40)
		if s.reading {
			for i, t := range u {
				x[i] = invert(t/uint64(k)*m + a[t%uint64(k)])
			}
			slices.Sort(x)
		}
	}
	s.delta += s.pos - start
}
func flag(p bool) uint64 {
	if p {
		return 1
	}
	return 0
}

// A subset with g islands is represented by two sets of separators.
func (s *stream) island(x []uint64, n int, depth int) {
	h := len(x)
	maxG := min(h, n-h+1)
	if depth >= 3 || n < 32 || s.plainOrder {
		s.subset(x, 0, uint64(n))
		return
	}
	var inside, space [limit]uint64
	g := 1
	use := false
	if !s.reading {
		space[0] = x[0]
		for i := 1; i < h; i++ {
			if x[i] != x[i-1]+1 {
				inside[g-1] = uint64(i - 1)
				space[g] = x[i] - uint64(i)
				g++
			}
		}
		a, b := stream{countOnly: true}, stream{countOnly: true}
		a.subset(x, 0, uint64(n))
		s.oldOrder += a.pos
		b.subset(inside[:g-1], 0, uint64(h-1))
		b.subset(space[:g], 0, uint64(n-h+1))
		use = b.pos+bits.Len(uint(maxG-1)) < a.pos

	}
	start := s.pos
	if s.word(flag(use), 1) == 0 {
		s.subset(x, 0, uint64(n))
	} else {
		s.nodes++
		g = 1 + int(s.pick(uint64(g-1), uint64(maxG)))
		s.subset(inside[:g-1], 0, uint64(h-1))
		s.subset(space[:g], 0, uint64(n-h+1))
		if s.reading {
			p := 0
			for i := range g {
				end := h
				if i < g-1 {
					end = int(inside[i]) + 1
				}
				for p < end {
					x[p] = space[i] + uint64(p)
					p++
				}
			}
		}
	}
	s.newOrder += s.pos - start
}
