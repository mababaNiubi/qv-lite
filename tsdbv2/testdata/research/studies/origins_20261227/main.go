package main

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"slices"
)

type point struct {
	ts   int64
	s, m int32
}

const sec = 1000000000

func div(t, d int64) int64 {
	q := t / d
	if t < 0 && t%d != 0 {
		q--
	}
	return q
}
func main() {
	f, e := os.Open(os.Args[2])
	if e != nil {
		panic(e)
	}
	defer f.Close()
	b := bufio.NewReaderSize(f, 1<<20)
	var buf [20]byte
	read := func(n int) {
		if _, e := io.ReadFull(b, buf[:n]); e != nil {
			panic(e)
		}
	}
	read(16)
	le := binary.LittleEndian
	if string(buf[:4]) != "PAN1" {
		panic("magic")
	}
	k, n := int(le.Uint32(buf[4:])), int(le.Uint64(buf[8:]))
	for range k {
		read(2)
		b.Discard(int(le.Uint16(buf[:])))
	}
	pts := make([]point, n)
	seen := make([]int32, k)
	ids := make([]int32, k)
	var sid, m int32
	m = 1
	budget, back := 0, 0
	for i := range pts {
		read(20)
		s := le.Uint32(buf[8:])
		if ids[s] == 0 {
			sid++
			ids[s] = sid
		}
		if seen[s] != m {
			seen[s] = m
			budget += 96
		}
		budget += 16
		pts[i] = point{int64(le.Uint64(buf[:])), ids[s], m}
		if i > 0 && pts[i].ts < pts[i-1].ts {
			back++
		}
		if (i+1)%4096 == 0 && budget >= 32<<20 {
			budget = 0
			m++
		}
	}
	fmt.Fprintln(os.Stderr, os.Args[1], k, n, back)
	slices.SortFunc(pts, func(a, b point) int {
		if a.s != b.s {
			return cmp.Compare(a.s, b.s)
		}
		return cmp.Compare(a.ts, b.ts)
	})
	for i := 1; i < n; i++ {
		if pts[i].s == pts[i-1].s && pts[i].ts == pts[i-1].ts {
			panic("duplicate")
		}
	}
	for _, age := range []int64{0, 120, 150} {
		for _, hrs := range []int64{1, 24, 744} {
			type key struct{ p, m int64 }
			remain := map[key]int{}
			byP := map[int64]int{}
			byM := map[int64]int{}
			S, M, P, G, R := 0, 0, 0, 0, 0
			var single [4]int
			short, forced := 0, 0
			mem := func(x point) int64 {
				if age == 0 {
					return int64(x.m)
				}
				return div(x.ts, age*sec)
			}
			for i := 0; i < n; {
				j := i + 1
				for j < n && pts[j].s == pts[i].s {
					j++
				}
				S++
				start := M
				local := map[int64]bool{}
				for a := i; a < j; {
					p := div(pts[a].ts, hrs*3600*sec)
					b := a + 1
					for b < j && div(pts[b].ts, hrs*3600*sec) == p {
						b++
					}
					P++
					byP[p]++
					if age == 0 && back > 0 && !slices.IsSortedFunc(pts[a:b], func(x, y point) int { return cmp.Compare(x.m, y.m) }) {
						slices.SortFunc(pts[a:b], func(x, y point) int { return cmp.Compare(x.m, y.m) })
					}
					for c := a; c < b; {
						mm := mem(pts[c])
						d := c + 1
						for d < b && mem(pts[d]) == mm {
							d++
						}
						G++
						local[mm] = true
						byM[mm] += d - c
						forced += (d - c + 511) / 512
						q := key{p, mm}
						v := remain[q]
						for l := d - c; l > 0; {
							u := min(l, 512-v)
							R++
							if u == 1 {
								switch {
								case j-i == 1:
									single[0]++
								case b-a == 1:
									single[1]++
								case d-c == 1:
									single[2]++
								default:
									single[3]++
								}
							}
							if u < 16 {
								short += u
							}
							v = (v + u) % 512
							l -= u
						}
						remain[q] = v
						c = d
					}
					a = b
				}
				M = start + len(local)
				i = j
			}
			peak := 0
			for _, v := range byM {
				peak = max(peak, v)
			}
			fmt.Println(os.Args[1], n, age, hrs, len(byP), len(byM), peak, len(remain), S, M, P, G, R, forced, single[0], single[1], single[2], single[3], short)
		}
	}
}
