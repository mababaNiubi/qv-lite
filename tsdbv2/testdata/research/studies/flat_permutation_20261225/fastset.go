//go:build ignore

package main

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

var lookup [16384]uint16
var fracValue [11172]float64

func prep() {
	must(len(book) == len(fracValue))
	for i, f := range book {
		fracValue[i] = float64(f.a) / float64(f.b)
	}
	i := 0
	for j := range lookup {
		for i < len(book) && fracValue[i] < float64(j)/16384 {
			i++
		}
		lookup[j] = uint16(i)
	}
}
func quickID(w uint64) uint64 {
	v := math.Abs(math.Float64frombits(w))
	if !(v < units) {
		return ^uint64(0)
	}
	j := int(v)
	f := v - float64(j)
	i := int(lookup[int(f*16384)])
	for i < len(book) && fracValue[i] < f {
		i++
	}
	for q := j*len(book) + i; q >= 0 && q >= j*len(book)+i-1; q-- {
		id := uint64(q)*4 + w>>63
		if value(id) == w {
			return id
		}
		if value(id+2) == w {
			return id + 2
		}
	}
	return ^uint64(0)
}

type batch struct {
	keys                                              [2048]uint64
	slots                                             [2048]uint16
	refs                                              [limit]uint16
	index                                             [limit]int
	ids, cuts, tmpKeys, labels, pos, marks, in, space [limit]uint64
	freq, order, aux                                  [limit]int
	counts                                            [256]uint16
	residues                                          [40000]byte
	class                                             [32]uint64
	out                                               [32768]byte
}

func (b *batch) find(w uint64) int {
	h := (w ^ (w >> 32)) * 0x9e3779b97f4a7c15 >> 53
	for b.slots[h] != 0 && b.keys[h] != w {
		h = (h + 1) & 2047
	}
	return int(h)
}
func (b *batch) sortIDs(a []uint64) {
	if len(a) < 48 {
		slices.Sort(a)
		return
	}
	var diff uint64
	first := a[0]
	for _, v := range a {
		diff |= v ^ first
	}
	src, dst := a, b.tmpKeys[:len(a)]
	for diff != 0 {
		shift := bits.TrailingZeros64(diff)
		diff &^= uint64(255) << shift
		clear(b.counts[:])
		for _, v := range src {
			b.counts[byte(v>>shift)]++
		}
		var acc uint16
		for i, c := range b.counts {
			b.counts[i] = acc
			acc += c
		}
		for _, v := range src {
			j := byte(v >> shift)
			dst[b.counts[j]] = v
			b.counts[j]++
		}
		src, dst = dst, src
	}
	if &src[0] != &a[0] {
		copy(a, src)
	}
}
func (b *batch) group(x []uint64) support {
	clear(b.slots[:])
	var prev uint64
	r, k, d := 0, 0, 0
	for i, v := range x {
		if i != 0 {
			if prev == v {
				continue
			}
			b.cuts[r-1] = uint64(i - 1)
		}
		prev = v
		h := b.find(v)
		if b.slots[h] == 0 {
			b.keys[h] = v
			k++
			b.slots[h] = uint16(k)
			id := quickID(v)
			if id != ^uint64(0) {
				b.ids[d] = id<<10 | uint64(k-1)
				d++
			} else {
				b.ids[limit-(k-d)] = v
			}
		}
		b.refs[r] = b.slots[h] - 1
		r++
	}
	b.sortIDs(b.ids[:d])
	for i, v := range b.ids[:d] {
		b.index[v&1023] = i
		b.ids[i] = v >> 10
	}
	raw := b.ids[limit-k+d:]
	b.sortIDs(raw)
	for i, v := range raw {
		b.index[b.slots[b.find(v)]-1] = d + i
	}
	copy(b.ids[d:k], raw)
	clear(b.freq[:k])
	for i, z := range b.refs[:r] {
		t := b.index[z]
		b.order[i] = t
		b.freq[t]++
	}
	return support{b.ids[:k], d, b.freq[:k], b.order[:r], b.cuts[:r-1]}
}

type writer struct {
	buf []byte
	pos int
}

// Wide overlapping stores preserve the partially occupied byte.
func (w *writer) put(v uint64, n int) {
	if n > 56 {
		w.put(v>>32, n-32)
		v &= 0xffffffff
		n = 32
	}
	i := w.pos >> 3
	off := w.pos & 7
	if w.buf != nil {
		a := uint64(w.buf[i]&byte(uint16(0xff00)>>off)) << 56
		binary.BigEndian.PutUint64(w.buf[i:], a|v<<(64-n-off))
	}
	w.pos += n
}

type part struct {
	lo, n uint64
	i, k  int
}

func (w *writer) set(x []uint64, n uint64, lo uint64) {
	var pending [64]part
	i, k, t := 0, len(x), 0
	for {
		if k > 0 && uint64(k) != n {
			if k == 1 {
				w.put(x[i]-lo, bits.Len64(n-1))
			} else if n <= 64 {
				var z uint64
				if w.buf != nil {
					for j, v := range x[i : i+k] {
						z += choose[v-lo][j+1]
					}
				}
				w.put(z, bits.Len64(choose[n][k]-1))
			} else {
				mid := n / 2
				l, r := i, i+k
				for l < r {
					m := (l + r) >> 1
					if x[m] < lo+mid {
						l = m + 1
					} else {
						r = m
					}
				}
				a := max(0, k-int(n-mid))
				c := min(k, int(mid))
				w.put(uint64(l-i-a), bits.Len(uint(c-a)))
				if l != i+k {
					pending[t] = part{lo + mid, n - mid, l, i + k - l}
					t++
				}
				k = l - i
				n = mid
				continue
			}
		}
		if t == 0 {
			return
		}
		t--
		p := pending[t]
		lo, n, i, k = p.lo, p.n, p.i, p.k
	}
}
func (w *writer) domain64(a []uint64, width int) {
	if len(a) == 0 {
		return
	}
	w.put(a[0], width)
	if len(a) > 1 {
		last := a[len(a)-1]
		w.put(last, width)
		w.set(a[1:len(a)-1], last-a[0]-1, a[0]+1)
	}
}
func (b *batch) members(w *writer, x []uint64) {
	if len(x) < 8 {
		w.domain64(x, 40)
		return
	}
	u := b.labels[:len(x)]
	front, back := 0, len(u)
	for _, v := range x {
		z := remap(v)
		if z < split*4 {
			u[front] = z
			front++
		} else {
			back--
			u[back] = z
		}
	}
	slices.Reverse(u[front:])
	var seen [625]uint64
	var tmp [32]uint64
	best, price, k := 0, math.Inf(1), 0
	for j, m := range moduli {
		clear(seen[:(m+63)/64])
		h := 0
		for _, a := range u {
			var t uint64
			switch j {
			case 0:
				t = a & 3
			case 1:
				t = a % 40
			case 2:
				t = a % 400
			case 3:
				t = a % 4000
			default:
				t = a % 40000
			}
			bit := uint64(1) << (t & 63)
			if seen[t>>6]&bit == 0 {
				if h == 32 {
					h++
					break
				}
				seen[t>>6] |= bit
				tmp[h] = t
				h++
			}
		}
		if h > 32 {
			continue
		}
		f := float64(h)
		v := float64(len(x)-2)*math.Log2(f/float64(m)) + f*math.Log2(float64(m)) - logs[h]
		if v < price {
			best, price, k = j, v, h
			copy(b.class[:], tmp[:h])
		}
	}
	classes := b.class[:k]
	slices.Sort(classes)
	for j, v := range classes {
		b.residues[v] = byte(j)
	}
	m := moduli[best]
	for i, v := range u {
		u[i] = v/m*uint64(k) + uint64(b.residues[v%m])
	}
	var a, c writer
	a.domain64(x, 40)
	c.set(classes, m, 0)
	c.domain64(u, 40)
	if c.pos+8 < a.pos {
		w.put(uint64(256+best*32+k-1), 9)
		w.set(classes, m, 0)
		w.domain64(u, 40)
	} else {
		w.put(0, 1)
		w.domain64(x, 40)
	}
}
func (b *batch) groupRank(w *writer, x []uint64, n int, level int) {
	h := len(x)
	if level >= 3 || n < 32 {
		w.set(x, uint64(n), 0)
		return
	}
	g := 1
	b.space[0] = x[0]
	for i := 1; i < h; i++ {
		if x[i] != x[i-1]+1 {
			b.in[g-1] = uint64(i - 1)
			b.space[g] = x[i] - uint64(i)
			g++
		}
	}
	var a, c writer
	a.set(x, uint64(n), 0)
	c.set(b.in[:g-1], uint64(h-1), 0)
	c.set(b.space[:g], uint64(n-h+1), 0)
	width := bits.Len(uint(min(h, n-h+1) - 1))
	if c.pos+width < a.pos {
		w.put(uint64(1<<width|(g-1)), width+1)
		w.set(b.in[:g-1], uint64(h-1), 0)
		w.set(b.space[:g], uint64(n-h+1), 0)
	} else {
		w.put(0, 1)
		w.set(x, uint64(n), 0)
	}
}

type node struct{ base, k, start, n, depth int }
type pool struct {
	n, h, bits int
	pos        [limit]uint64
}

func (b *batch) assign(w *writer, a support, pools *[2]pool) {
	var stack [12]node
	t := 1
	stack[0] = node{0, len(a.freq), 0, len(a.order), 0}
	for t != 0 {
		t--
		q := stack[t]
		start, n, base, k := q.start, q.n, q.base, q.k
		if n == 2 {
			w.put(uint64(a.order[start]-base), 1)
			continue
		}
		m := k >> 1
		h := b.index[base+m] - start
		x := a.order[start : start+n]
		l, r := 0, h
		for i, v := range x {
			if v < base+m {
				b.pos[l] = uint64(i)
				b.aux[l] = v
				l++
			} else {
				b.aux[r] = v
				r++
			}
		}
		copy(x, b.aux[:n])
		before := w.pos
		b.groupRank(w, b.pos[:h], n, q.depth)
		if pools != nil && (q.depth == 3 || q.depth == 4) {
			p := &pools[q.depth-3]
			p.bits += w.pos - before
			for _, v := range b.pos[:h] {
				p.pos[p.h] = v + uint64(p.n)
				p.h++
			}
			p.n += n
		}
		if k-m > 1 {
			stack[t] = node{base + m, k - m, start + h, n - h, q.depth + 1}
			t++
		}
		if m > 1 {
			stack[t] = node{base, m, start, h, q.depth + 1}
			t++
		}
	}
}
func (b *batch) frame(x []uint64, a support, pools *[2]pool) []byte {
	k, r := len(a.ids), len(a.order)
	w := writer{buf: b.out[10:]}
	b.members(&w, a.ids[:a.a])
	w.domain64(a.ids[a.a:], 64)
	w.set(a.cut, uint64(len(x)-1), 0)
	if k == 2 {
		w.put(uint64(a.order[0]), 1)
	} else if k > 2 {
		t := 0
		for i, f := range a.freq {
			b.index[i] = t
			t += f
			b.marks[i] = uint64(t - 1)
		}
		w.set(b.marks[:k-1], uint64(r-1), 0)
		b.assign(&w, a, pools)
	}
	buf := b.out[:10]
	buf[0] = 0xA3
	buf[1] = 1
	le.PutUint16(buf[2:], uint16(len(x)))
	le.PutUint16(buf[4:], uint16(k))
	le.PutUint16(buf[6:], uint16(a.a))
	le.PutUint16(buf[8:], uint16(r))
	cost := (w.pos + 7) / 8
	if cost >= len(x)*8 {
		buf[1] = 0
		for _, v := range x {
			buf = le.AppendUint64(buf, v)
		}
	} else {
		buf = buf[:10+cost]
	}
	return le.AppendUint32(buf, crc32.ChecksumIEEE(buf))
}
