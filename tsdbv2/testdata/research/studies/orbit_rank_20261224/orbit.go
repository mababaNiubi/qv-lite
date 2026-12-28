//go:build ignore

package main

import (
	"hash/crc32"
	"math/bits"
)

var small [65][65]uint64
var sparseC [1024][8]uint64

func init() {
	for i := range small {
		small[i][0] = 1
		for j := 1; j <= i; j++ {
			small[i][j] = small[i-1][j-1] + small[i-1][j]
		}
	}
	for i := range sparseC {
		sparseC[i][0] = 1
		for j := 1; j <= min(i, 7); j++ {
			sparseC[i][j] = sparseC[i-1][j-1] + sparseC[i-1][j]
		}
	}
}
func choices(n, h int) uint64 {
	if h <= 7 {
		return sparseC[n][h]
	}
	return small[n][h]
}
func costRank(n, h int) int { return (bits.Len64(choices(n, h)-1) + 7) / 8 }
func putRank(b []byte, v uint64, n int) []byte {
	for range n {
		b = append(b, byte(v))
		v >>= 8
	}
	return b
}

type subset [16]uint64

func mask(n int) uint64 { return uint64(1)<<n - 1 }
func rankSet(s []uint64, n, h int) uint64 {
	var z uint64
	j := 0
	for i, w := range s {
		for w != 0 {
			j++
			z += choices(64*i+bits.TrailingZeros64(w), j)
			w &= w - 1
		}
	}
	must(j == h && z < choices(n, h))
	return z
}
func unrank(s []uint64, n, h int, z uint64) bool {
	if z >= choices(n, h) {
		return false
	}
	for j := h; j > 0; j-- {
		l, r := j-1, n
		for l+1 < r {
			m := (l + r) / 2
			if choices(m, j) <= z {
				l = m
			} else {
				r = m
			}
		}
		z -= choices(l, j)
		s[l/64] |= 1 << (l % 64)
		n = l
	}
	return z == 0
}
func flip(s []uint64, n int) {
	for i := range s {
		s[i] ^= mask(min(64, n-i*64))
	}
}

type orbit struct {
	states [limit]uint64
	prefix [limit]int
	set    subset
}

func (o *orbit) detect(x []uint64) (p, r int) {
	o.set = subset{}
	o.states[0] = x[0]
	for i, w := range x[1:] {
		if w != x[i] {
			o.set[i/64] |= 1 << (i % 64)
			r++
			o.states[r] = w
		}
	}
	if r == 0 {
		return 1, 0
	}
	for i := 1; i <= r; i++ {
		j := o.prefix[i-1]
		for j > 0 && o.states[i] != o.states[j] {
			j = o.prefix[j-1]
		}
		if o.states[i] == o.states[j] {
			j++
		}
		o.prefix[i] = j
	}
	p = r + 1 - o.prefix[r]
	if 2*p > r+1 {
		return 0, r
	}
	return
}

// Header stores the mode, n, p and r. A CRC follows the payload.
func (o *orbit) encode(b []byte, x []uint64, p, r int) []byte {
	n := len(x)
	m := n - 1
	mode := byte(0)
	cost := 8 * n
	h := min(r, m-r)
	s := o.set[:(m+63)/64]
	if p > 0 {
		mode = 1
		if h <= 7 {
			cost = costRank(m, h)
		} else {
			mode = 2
			cost = 0
			for i, w := range s {
				cost += 1 + costRank(min(64, m-64*i), bits.OnesCount64(w))
			}
			if cost >= (m+7)/8 {
				mode = 3
				cost = (m + 7) / 8
			}
		}
		if cost+8*p >= 8*n {
			mode = 0
		}
	}
	b = append(b[:0], 0xA1, mode)
	b = le.AppendUint16(b, uint16(n))
	if mode == 0 {
		p = 0
		r = 0
	}
	b = le.AppendUint16(b, uint16(p))
	b = le.AppendUint16(b, uint16(r))
	if mode == 0 {
		for _, w := range x {
			b = le.AppendUint64(b, w)
		}
	} else {
		for _, w := range o.states[:p] {
			b = le.AppendUint64(b, w)
		}
		switch mode {
		case 1:
			if h != r {
				flip(s, m)
			}
			z := rankSet(s, m, h)
			if h != r {
				flip(s, m)
			}
			b = putRank(b, z, cost)
		case 2:
			for i, w := range s {
				t := min(64, m-64*i)
				c := bits.OnesCount64(w)
				b = append(b, byte(c))
				b = putRank(b, rankSet(s[i:i+1], t, c), costRank(t, c))
			}
		case 3:
			for i, w := range s {
				b = putRank(b, w, min(8, cost-i*8))
			}
		}
	}
	return le.AppendUint32(b, crc32.ChecksumIEEE(b))
}
func recoverOrbit(b []byte, out []uint64) bool {
	n := len(out)
	if n < 1 || n > limit || len(b) < 12 || b[0] != 0xA1 || int(le.Uint16(b[2:])) != n || crc32.ChecksumIEEE(b[:len(b)-4]) != le.Uint32(b[len(b)-4:]) {
		return false
	}
	p, r := int(le.Uint16(b[4:])), int(le.Uint16(b[6:]))
	v := b[8 : len(b)-4]
	m := n - 1
	if b[1] == 0 {
		if len(v) != 8*n || p != 0 || r != 0 {
			return false
		}
		for i := range out {
			out[i] = le.Uint64(v[i*8:])
		}
		return true
	}
	if r > m || p < 1 || len(v) < 8*p || (r == 0 && p != 1) || (r > 0 && (p < 2 || 2*p > r+1)) {
		return false
	}
	a := v[:8*p]
	v = v[8*p:]
	var set subset
	s := set[:(m+63)/64]
	read := func(k int) uint64 {
		var z uint64
		for i, u := range v[:k] {
			z |= uint64(u) << (i * 8)
		}
		v = v[k:]
		return z
	}
	switch b[1] {
	case 1:
		h := min(r, m-r)
		if h > 7 || len(v) != costRank(m, h) || !unrank(s, m, h, read(len(v))) {
			return false
		}
		if h != r {
			flip(s, m)
		}
	case 2:
		for i := range s {
			if len(v) == 0 {
				return false
			}
			c := int(read(1))
			t := min(64, m-64*i)
			if c > t || len(v) < costRank(t, c) || !unrank(s[i:i+1], t, c, read(costRank(t, c))) {
				return false
			}
		}
	case 3:
		if len(v) != (m+7)/8 {
			return false
		}
		for i := range s {
			s[i] = read(min(8, len(v)))
		}
	default:
		return false
	}
	if len(v) != 0 {
		return false
	}
	start, k := 0, 0
	for i, w := range s {
		for w != 0 {
			end := 64*i + bits.TrailingZeros64(w) + 1
			if end >= n {
				return false
			}
			u := le.Uint64(a[8*(k%p):])
			for j := start; j < end; j++ {
				out[j] = u
			}
			start = end
			k++
			w &= w - 1
		}
	}
	if k != r {
		return false
	}
	u := le.Uint64(a[8*(k%p):])
	for j := start; j < n; j++ {
		out[j] = u
	}
	return true
}
