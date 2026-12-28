//go:build ignore

package main

import (
	"hash/crc32"
	"math/bits"
)

// Four uint16 lanes per word store the populations preceding each of
// the sixteen position masks. Deleting an occupied bit cannot borrow.
type slots16 struct {
	m      [16]uint64
	before [4]uint64
}

const lanes uint64 = 0x0001000100010001

var sparse [limit + 1][8]uint64

func init() {
	for n := range sparse {
		sparse[n][0] = 1
		for k := 1; k <= min(7, n); k++ {
			sparse[n][k] = sparse[n-1][k-1] + sparse[n-1][k]
		}
	}
}
func ones(n int) uint64 { return uint64(1)<<n - 1 }
func (s *slots16) start() int {
	s.before = [4]uint64{}
	cnt := 0
	for i, v := range s.m {
		s.before[i>>2] |= uint64(cnt) << ((i & 3) * 16)
		cnt += bits.OnesCount64(v)
	}
	return cnt
}
func (s *slots16) remove(p int) int {
	i := p >> 6
	u := i >> 2
	shift := (i & 3) * 16
	mask := uint64(1) << (p & 63)
	z := int(uint16(s.before[u]>>shift)) + bits.OnesCount64(s.m[i]&(mask-1))
	s.m[i] &= ^mask
	s.before[u] -= lanes << (shift + 16)
	for j := u + 1; j < 4; j++ {
		s.before[j] -= lanes
	}
	return z
}
func (s *slots16) take(z int) int {
	for i, v := range s.m {
		c := bits.OnesCount64(v)
		if z >= c {
			z -= c
			continue
		}
		must(z >= 0)
		for range z {
			v &= v - 1
		}
		p := bits.TrailingZeros64(v)
		s.m[i] &= ^(uint64(1) << p)
		return i*64 + p
	}
	panic("rank")
}
func ways(n, h int) uint64 {
	if h <= 7 {
		return sparse[n][h]
	}
	return choose[n][h]
}
func undo(z uint64, n int, a []int) {
	for j := len(a); j > 0; j-- {
		l, r := j-1, n
		for l+1 < r {
			m := (l + r) >> 1
			if ways(m, j) <= z {
				l = m
			} else {
				r = m
			}
		}
		a[j-1] = l
		z -= ways(l, j)
		n = l
	}
	must(z == 0)
}

// Each batch covers a product of subset spaces fitting in 63 bits.
type pack63 struct {
	code, radix uint64
	used        int
}

func (v *pack63) finish(w *writer) {
	if v.used != 0 {
		w.put(v.code, bits.Len64(v.radix-1))
	}
	*v = pack63{radix: 1}
}
func (v *pack63) add(w *writer, z, r uint64) {
	width := bits.Len64(r - 1)
	if v.used+width > 63 {
		v.finish(w)
	}
	v.code += z * v.radix
	v.radix *= r
	v.used += width
}

type unpack63 struct {
	code uint64
	left int
}

func (u *unpack63) next(s *stream, n int, fs []int, r uint64) uint64 {
	if u.left == 0 {
		prod := uint64(1)
		width := 0
		for _, h := range fs {
			if n == h || n > 64 && h > 7 {
				break
			}
			v := ways(n, h)
			width += bits.Len64(v - 1)
			if width > 63 {
				break
			}
			prod *= v
			n -= h
			u.left++
		}
		must(u.left > 0)
		u.code = s.pick(0, prod)
	}
	u.left--
	t := u.code / r
	v := u.code - t*r
	u.code = t
	return v
}
func emit(w *writer, s *slots16, fs, positions []int, work []int) {
	n := s.start()
	var p pack63
	p.radix = 1
	for _, h := range fs {
		if n == h {
			break
		}
		if h <= 7 || n <= 64 {
			var v uint64
			if h == 1 {
				v = uint64(s.remove(positions[0]))
			} else {
				for j, pos := range positions[:h] {
					rank := s.remove(pos) + j
					v += ways(rank, j+1)
				}
			}
			p.add(w, v, ways(n, h))
		} else {
			p.finish(w)
			for j, pos := range positions[:h] {
				work[j] = s.remove(pos) + j
			}
			have := 0
			for off := 0; off < n && have < h; off += 64 {
				size := min(64, n-off)
				a := max(0, h-have-(n-off-size))
				b := min(size, h-have)
				c := 0
				var z uint64
				for have < h && work[have] < off+size {
					c++
					z += choose[work[have]-off][c]
					have++
				}
				w.put(uint64(c-a), bits.Len(uint(b-a)))
				w.put(z, bits.Len64(choose[size][c]-1))
			}
		}
		positions = positions[h:]
		n -= h
	}
	p.finish(w)
}
func recoverGroup(s *stream, f *slots16, fs []int, out []int, base int) {
	n := f.start()
	var u unpack63
	var work [limit]int
	for i, h := range fs {
		must(h > 0 && h <= n)
		if n == h {
			for j, v := range f.m {
				for v != 0 {
					out[j*64+bits.TrailingZeros64(v)] = base + i
					v &= v - 1
				}
			}
			n = 0
			break
		}
		if h <= 7 || n <= 64 {
			z := u.next(s, n, fs[i:], ways(n, h))
			undo(z, n, work[:h])
		} else {
			have := 0
			for off := 0; off < n && have < h; off += 64 {
				size := min(64, n-off)
				a := max(0, h-have-(n-off-size))
				b := min(size, h-have)
				c := a + int(s.pick(0, uint64(b-a+1)))
				z := s.pick(0, choose[size][c])
				undo(z, size, work[have:have+c])
				for j := have; j < have+c; j++ {
					work[j] += off
				}
				have += c
			}
			must(have == h)
		}
		for j, pos := range work[:h] {
			out[f.take(pos-j)] = base + i
		}
		n -= h
	}
	must(n == 0 && u.left == 0)
}
func windows(a support, w *writer, d *stream, win bool, m *[4]slots16) int {
	n, k := len(a.order), len(a.freq)
	if !win || k < 4 {
		for j := 0; j < n; j += 64 {
			m[0].m[j>>6] = ones(min(n-j, 64))
		}
		return 1
	}
	var left [4]int
	for i, h := range a.freq {
		left[4*i/k] += h
	}
	for start := 0; start < n; start += 64 {
		width := min(n-start, 64)
		free := ones(width)
		rest := n - start
		space := width
		for j := 0; j < 3; j++ {
			rest -= left[j]
			low := max(0, space-rest)
			high := min(space, left[j])
			var z, selected uint64
			c := 0
			if d == nil {
				for t, v := range a.order[start : start+width] {
					if 4*v/k == j {
						bit := uint64(1) << t
						c++
						z += choose[bits.OnesCount64(free&(bit-1))][c]
						selected |= bit
					}
				}
				w.put(uint64(c-low), bits.Len(uint(high-low)))
				w.put(z, bits.Len64(choose[space][c]-1))
			} else {
				c = low + int(d.pick(0, uint64(high-low+1)))
				z = d.pick(0, choose[space][c])
				var p [64]int
				undo(z, space, p[:c])
				v := free
				l := 0
				for _, t := range p[:c] {
					for l < t {
						v &= v - 1
						l++
					}
					selected |= v & -v
				}
			}
			m[j].m[start>>6] = selected
			left[j] -= c
			space -= c
			free &^= selected
		}
		m[3].m[start>>6] = free
		left[3] -= space
	}
	return 4
}
func (b *batch) flat(x []uint64, a support, win bool) []byte {
	k, r := len(a.ids), len(a.order)
	w := writer{buf: b.out[10:]}
	b.members(&w, a.ids[:a.a])
	w.domain64(a.ids[a.a:], 64)
	w.set(a.cut, uint64(len(x)-1), 0)
	if k == 2 {
		w.put(uint64(a.order[0]), 1)
	} else if k > 2 {
		t := 0
		for i, h := range a.freq {
			b.index[i] = t
			t += h
			b.marks[i] = uint64(t - 1)
		}
		w.set(b.marks[:k-1], uint64(r-1), 0)
		for pos, j := range a.order {
			b.aux[b.index[j]] = pos
			b.index[j]++
		}
		var m [4]slots16
		groups := windows(a, &w, nil, win, &m)
		from := 0
		for j := range groups {
			lo, hi := (j*k+groups-1)/groups, ((j+1)*k+groups-1)/groups
			to := b.index[hi-1]
			emit(&w, &m[j], a.freq[lo:hi], b.aux[from:to], b.order[:])
			from = to
		}
	}
	buf := b.out[:10]
	buf[0] = 0xA4
	if win {
		buf[0] = 0xA5
	}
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
