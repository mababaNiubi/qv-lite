//go:build ignore

package main

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

const limit = 1024

var le = binary.LittleEndian

type frac struct{ a, b int }

var book []frac

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
func init() {
	for d := 1; d <= 10000; d++ {
		if d > 64 && d != 100 && d != 1000 && d != 10000 {
			continue
		}
		for p := 0; p < d; p++ {
			if gcd(p, d) == 1 {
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
			if gcd(p, d) == 1 {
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

type ioCode struct {
	e *arEnc
	d *arDec
}

func (c ioCode) take(a, b, t int) {
	if c.e != nil {
		c.e.encode(uint32(a), uint32(b), uint32(t))
	} else {
		c.d.take(uint32(a), uint32(b), uint32(t))
	}
}
func (c ioCode) uniform(x uint64, n int) (v uint64) {
	for n > 0 {
		m := min(16, n)
		n -= m
		t := 1 << m
		u := int(x>>n) & (t - 1)
		if c.d != nil {
			u = int(c.d.at(uint32(t)))
		}
		c.take(u, 1, t)
		v = v<<m | uint64(u)
	}
	return
}

type counts [2]int

func (c ioCode) event(p *counts, yes bool) bool {
	a, t := p[0]+1, p[0]+p[1]+2
	if c.d != nil {
		yes = int(c.d.at(uint32(t))) >= a
	}
	if yes {
		c.take(a, t-a, t)
		p[1]++
	} else {
		c.take(0, a, t)
		p[0]++
	}
	return yes
}
func sequence(c ioCode, x []uint64, mode, width int, ids map[uint64]int, cat []uint64) bool {
	var tree, after [limit + 1]int
	var dict [limit + 1]uint64
	var reuse, follow, public counts
	prev, count := 0, 0
	for i, w := range x {
		id := ids[w]
		next := after[prev]
		if mode == 2 && next != 0 && c.event(&follow, id == next) {
			id = next
		} else if mode > 0 && i > 0 && c.event(&reuse, id != 0) {
			if c.d != nil {
				v := int(c.d.at(uint32(i)))
				pos := 0
				for k := limit; k > 0; k >>= 1 {
					if j := pos + k; j <= limit && tree[j] <= v {
						v -= tree[j]
						pos = j
					}
				}
				id = pos + 1
				if id > count {
					return false
				}
			}
			low, high := 0, 0
			for j := id - 1; j > 0; j &= j - 1 {
				low += tree[j]
			}
			for j := id; j > 0; j &= j - 1 {
				high += tree[j]
			}
			c.take(low, high-low, i)
		} else {
			var a uint64
			if c.e != nil {
				a = cat[i]
			}
			if c.event(&public, a < 1<<width) {
				u := c.uniform(a, width)
				if c.d != nil {
					w = value(u)
				}
			} else {
				w = c.uniform(w, 64)
			}
			count++
			id = count
			dict[id] = w
			if mode > 0 && c.e != nil {
				ids[w] = id
			}
		}
		x[i] = dict[id]
		if mode > 0 {
			for j := id; j <= limit; j += j & -j {
				tree[j]++
			}
			after[prev] = id
			prev = id
		}
	}
	return true
}
func frame(x []uint64, m int, cat []uint64, width int) []byte {
	e := arEnc{high: 0xffffffff}
	must(sequence(ioCode{e: &e}, x, m, width, make(map[uint64]int), cat))
	b := make([]byte, 8)
	b[0] = 1
	b[1] = byte(m)
	b[2] = byte(width)
	le.PutUint16(b[4:], uint16(len(x)))
	payload := e.finish()
	if len(payload) >= len(x)*8 {
		b[1] = 3
		for _, w := range x {
			b = le.AppendUint64(b, w)
		}
	} else {
		b = append(b, payload...)
	}
	le.PutUint16(b[6:], uint16(len(b)+4))
	return le.AppendUint32(b, crc32.ChecksumIEEE(b))
}
func decode(b []byte, y []uint64) bool {
	n := len(b)
	if n < 13 || b[0] != 1 || b[1] > 3 || b[2] > 40 || b[3] != 0 || int(le.Uint16(b[4:])) != len(y) || len(y) > limit || len(y) == 0 || int(le.Uint16(b[6:])) != n || le.Uint32(b[n-4:]) != crc32.ChecksumIEEE(b[:n-4]) {
		return false
	}
	p := b[8 : n-4]
	if b[1] == 3 {
		if len(p) != 8*len(y) {
			return false
		}
		for i := range y {
			y[i] = le.Uint64(p[i*8:])
		}
		return true
	}
	return sequence(ioCode{d: newArDec(p)}, y, int(b[1]), int(b[2]), nil, nil)
}
func catalog(x []uint64) ([]uint64, int) {
	a := make([]uint64, len(x))
	width := 1
	for i, w := range x {
		a[i] = rank(w)
		if a[i] < 1<<40 {
			width = max(width, bits.Len64(a[i]))
		}
	}
	return a, width
}
