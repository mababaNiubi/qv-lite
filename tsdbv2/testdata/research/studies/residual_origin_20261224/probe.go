//go:build ignore

package main

import (
	"fmt"
	"math"
	"os"
	"slices"
)

func main() {
	fmt.Println("name,id,block,n,bytes,repair,step,eBytes,nz,carry,wrong,zero,phase,refit,conflict,pair,alias,within,large,absolute,exactPrev,example")
	panels()
	if os.Args[2] != "train" {
		external()
		controls()
	}
}
func measure(name string, id int, x []uint64, part string) {
	var w worker
	w.s.predict = true
	var b []byte
	var y [limit]uint64
	for j, v := range blocks([][]uint64{x}) {
		var c cost
		b, c = w.fast(b, v, true)
		if b[1]&stepFlag == 0 {
			continue
		}
		n := len(v)
		must(restoreBlock(b, y[:n]) && slices.Equal(v, y[:n]))
		cut := 12 + c.Grid
		S := int64(le.Uint32(b[cut-6:]))
		size := len(b) - cut - int(le.Uint16(b[cut-2:])) - c.Repair
		must(len(pack(&w.s, nil, w.b[:n], &cost{})) == size)
		q := w.s.q[:n]
		K := make([]int64, n)
		within, large, absolute, exactPrev := 0, 0, 0, 0
		nearest := map[int64]int64{}
		raw := map[[3]int64]int64{}
		prev, a := int64(0), int64(0)
		nz, carry, wrong, conflict, pair, alias := 0, 0, 0, 0, 0, 0
		seen := map[[3]int64]int{}
		pairs := map[[2]int64]int64{}
		levels := map[int64]int64{}
		ex := "-"
		for i, t := range q {
			k, e := int64(w.a[i]), int64(w.b[i])
			K[i] = a + k
			must(t-prev == project(int32(k), uint32(S))+e)
			pred := (K[i]*S+unit/2)>>14 - (a*S+unit/2)>>14 - project(int32(k), uint32(S))
			if e != 0 {
				nz++
				if k == 0 {
					within++
				} else if abs64(e) > 1 {
					large++
				}
				if pred == e {
					carry++
				}
			}
			if e != pred {
				wrong++
			}
			near := (t*unit + S/2) / S
			if u, ok := nearest[near]; ok && u != t {
				absolute = 1
			}
			nearest[near] = t
			if i > 0 {
				key3 := [3]int64{a, K[i], int64(v[i-1])}
				if u, ok := raw[key3]; ok && u != t {
					exactPrev = 1
				}
				raw[key3] = t
				key := [3]int64{a, K[i], prev}
				if h, ok := seen[key]; ok && q[h] != t {
					conflict = 1
					if ex == "-" {
						ex = fmt.Sprintf("i%d/%d K%d>%d q%d>%d/%d e%d/%d raw%.12g>%.12g/%.12g", h, i, a, K[i], prev, q[h], t, w.b[h], e, math.Float64frombits(v[i-1]), math.Float64frombits(v[h]), math.Float64frombits(v[i]))
					}
				}
				seen[key] = i
				key2 := [2]int64{a, K[i]}
				if u, ok := pairs[key2]; ok && u != e {
					pair = 1
				}
				pairs[key2] = e
			}
			if u, ok := levels[K[i]]; ok && u != t {
				alias = 1
			}
			levels[K[i]] = t
			prev, a = t, K[i]
		}
		span := func(s int64) (int64, int64) {
			var lo, hi int64
			for i, t := range q {
				r := t*unit - K[i]*s
				lo = min(lo, r)
				hi = max(hi, r)
			}
			return hi - lo, hi
		}
		d, f := span(S)
		phase, fit, zero := 0, 0, 0
		if wrong == 0 {
			zero = 1
		}
		if d < unit {
			phase = 1
		}
		s := S
		if phase == 0 && alias == 0 {
			l, r := int64(1), int64(1<<32-1)
			for l < r {
				m := (l + r) / 2
				u, _ := span(m)
				z, _ := span(m + 1)
				if u <= z {
					r = m
				} else {
					l = m + 1
				}
			}
			s = l
			d, f = span(s)
		}
		if d < unit {
			fit = 1
			for i, t := range q {
				must((K[i]*s+f)>>14 == t)
			}
		}
		fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%s\n", name, id, j, n, len(b), c.Repair, S, size, nz, carry, wrong, zero, phase, fit, conflict, pair, alias, within, large, absolute, exactPrev, ex)
	}
}
