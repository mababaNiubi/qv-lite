//go:build ignore

package main

import (
	"math"

	"slices"
)

type support struct {
	ids   []uint64
	a     int
	freq  []int
	order []int
	cut   []uint64
}

func collect(x []uint64) support {
	var s support
	m := make(map[uint64]int)
	var runs []uint64
	for i, w := range x {
		if i != 0 && x[i-1] == w {
			continue
		}
		if i > 0 {
			s.cut = append(s.cut, uint64(i-1))
		}
		if _, ok := m[w]; !ok {
			m[w] = 0
			id := rank(w)
			if id != ^uint64(0) {
				s.ids = append(s.ids, id)
			}
		}
		runs = append(runs, w)
	}
	s.a = len(s.ids)
	slices.Sort(s.ids)
	for i, u := range s.ids {
		m[value(u)] = i + 1
	}
	for w, z := range m {
		if z == 0 {
			s.ids = append(s.ids, w)
		}
	}
	slices.Sort(s.ids[s.a:])
	for i := s.a; i < len(s.ids); i++ {
		m[s.ids[i]] = i + 1
	}
	s.freq = make([]int, len(m))
	s.order = make([]int, len(runs))
	for i, w := range runs {
		j := m[w] - 1
		s.order[i] = j
		s.freq[j]++
	}
	return s
}

var logs [limit + 1]float64

func init() {
	for i := 1; i <= limit; i++ {
		logs[i] = logs[i-1] + math.Log2(float64(i))
	}
}
func lg(n, h int) float64 { return logs[n] - logs[h] - logs[n-h] }
func setPrice(a []uint64, width int) float64 {
	k := len(a)
	if k <= 1 {
		return float64(k * width)
	}
	u := a[k-1] - a[0] - 1
	v := float64(2*width) - logs[k-2]
	for i := 0; i < k-2; i++ {
		v += math.Log2(float64(u - uint64(i)))
	}
	return v
}
func (s support) prices(n int) (v, c, f, p float64) {
	k, r := len(s.ids), len(s.order)
	v = setPrice(s.ids[:s.a], 40) + setPrice(s.ids[s.a:], 64)
	c = lg(n-1, r-1)
	if k == 2 {
		p = 1
	} else if k > 2 {
		f = lg(r-1, k-1)
		p = logs[r]
		for _, a := range s.freq {
			p -= logs[a]
		}
	}
	return
}
