//go:build ignore

package main

import (
	"hash/crc32"
	"math/bits"
	"slices"
)

var choose [65][65]uint64

func init() {
	for i := range choose {
		choose[i][0] = 1
		for k := 1; k <= i; k++ {
			choose[i][k] = choose[i-1][k-1] + choose[i-1][k]
		}
	}
}

type stream struct {
	mode                                           byte
	countOnly, plainSet, plainOrder                bool
	before, delta, uses, oldOrder, newOrder, nodes int
	b                                              []byte
	pos                                            int
	reading                                        bool
	end                                            [3]int
}

func (s *stream) word(x uint64, w int) uint64 {
	if s.countOnly {
		s.pos += w
		return x
	}
	var y uint64
	for w > 0 {
		i := s.pos >> 3
		off := s.pos & 7
		j := min(8-off, w)
		if s.reading {
			if i >= len(s.b) {
				panic("short")
			}
			y = y<<j | uint64((s.b[i]>>(8-off-j))&byte(1<<j-1))
		} else {
			if off == 0 {
				s.b = append(s.b, 0)
			}
			s.b[i] |= byte((x>>(w-j))&uint64(1<<j-1)) << (8 - off - j)
		}
		s.pos += j
		w -= j
	}
	if s.reading {
		return y
	}
	return x
}
func (s *stream) pick(v, ways uint64) uint64 {
	z := s.word(v, bits.Len64(ways-1))
	must(z < ways)
	return z
}

// Co-lex rank inside a fixed cardinality set. For large domains, first
// identify the two populations, then rank each resulting subset.
func (s *stream) subset(x []uint64, lo, n uint64) {
	h := len(x)
	if h == 0 {
		return
	}
	must(uint64(h) <= n)
	if uint64(h) == n {
		if s.reading {
			for i := range x {
				x[i] = lo + uint64(i)
			}
		}
		return
	}
	if h == 1 {
		x[0] = lo + s.pick(x[0]-lo, n)
		return
	}
	if n <= 64 {
		var z uint64
		if !s.reading {
			for i, v := range x {
				z += choose[v-lo][i+1]
			}
		}
		z = s.pick(z, choose[n][h])
		if s.reading {
			end := int(n)
			for j := h; j > 0; j-- {
				l, r := j-1, end
				for l+1 < r {
					m := (l + r) / 2
					if choose[m][j] <= z {
						l = m
					} else {
						r = m
					}
				}
				x[j-1] = lo + uint64(l)
				z -= choose[l][j]
				end = l
			}
		}
		return
	}
	half := n / 2
	minL := int(uint64(h) - min(uint64(h), n-half))
	maxL := int(min(uint64(h), half))
	left := minL
	if !s.reading {
		left, _ = slices.BinarySearch(x, lo+half)
	}
	left = minL + int(s.pick(uint64(left-minL), uint64(maxL-minL+1)))
	s.subset(x[:left], lo, half)
	s.subset(x[left:], lo+half, n-half)
}
func (s *stream) domain(x []uint64, w int) {
	k := len(x)
	if k == 0 {
		return
	}
	x[0] = s.word(x[0], w)
	if k == 1 {
		return
	}
	x[k-1] = s.word(x[k-1], w)
	must(x[k-1] > x[0])
	s.subset(x[1:k-1], x[0]+1, x[k-1]-x[0]-1)
}

type work struct {
	pos [limit]uint64
	tmp [limit]int
}

func (s *stream) assign(w *work, order []int, freq []int, base, depth int) {
	if len(freq) == 1 {
		if s.reading {
			for i := range order {
				order[i] = base
			}
		}
		return
	}
	m := len(freq) / 2
	h := 0
	for _, f := range freq[:m] {
		h += f
	}
	l, r := order[:h], order[h:]
	if !s.reading {
		a, b := 0, h
		for i, id := range order {
			if id < base+m {
				w.pos[a] = uint64(i)
				w.tmp[a] = id
				a++
			} else {
				w.tmp[b] = id
				b++
			}
		}
		copy(order, w.tmp[:len(order)])
		s.island(w.pos[:h], len(order), depth)
		s.assign(w, l, freq[:m], base, depth+1)
		s.assign(w, r, freq[m:], base+m, depth+1)
	} else {
		// Subset positions must survive the recursive calls.
		pos := make([]uint64, h)
		s.island(pos, len(order), depth)
		s.assign(w, l, freq[:m], base, depth+1)
		s.assign(w, r, freq[m:], base+m, depth+1)
		a, b := 0, 0
		for i := range order {
			if a < h && pos[a] == uint64(i) {
				w.tmp[i] = l[a]
				a++
			} else {
				w.tmp[i] = r[b]
				b++
			}
		}
		copy(order, w.tmp[:len(order)])
	}
}
func (s *stream) path(a *support, n int) {
	k, r := len(a.ids), len(a.order)
	s.members(a.ids[:a.a])
	s.domain(a.ids[a.a:], 64)
	s.end[0] = s.pos
	s.subset(a.cut, 0, uint64(n-1))
	s.end[1] = s.pos
	s.end[2] = s.pos
	if k == 1 {
		return
	}
	if k == 2 {
		start := int(s.word(uint64(a.order[0]), 1))
		if s.reading {
			for i := range a.order {
				a.order[i] = (start + i) & 1
			}
		}
		return
	}
	marks := make([]uint64, k-1)
	t := 0
	if !s.reading {
		for i := range marks {
			t += a.freq[i]
			marks[i] = uint64(t - 1)
		}
	}
	s.subset(marks, 0, uint64(r-1))
	if s.reading {
		for i, z := range marks {
			a.freq[i] = int(z) + 1 - t
			t += a.freq[i]
		}
		a.freq[k-1] = r - t
	}
	s.end[2] = s.pos
	if s.reading && s.mode >= 0xA4 {
		var m [4]slots16
		groups := windows(*a, nil, s, s.mode == 0xA5, &m)
		for j := range groups {
			lo, hi := (j*k+groups-1)/groups, ((j+1)*k+groups-1)/groups
			recoverGroup(s, &m[j], a.freq[lo:hi], a.order, lo)
		}
		return
	}
	var w work
	s.assign(&w, a.order, a.freq, 0, 0)
}
func writePath(x []uint64, a support) []byte { return (&stream{}).write(x, a) }
func (s *stream) write(x []uint64, a support) []byte {
	n := len(x)
	s.path(&a, n)
	b := []byte{0xA3, 1}
	for _, v := range []int{n, len(a.ids), a.a, len(a.order)} {
		b = le.AppendUint16(b, uint16(v))
	}
	if len(s.b) >= 8*n {
		b[1] = 0
		for _, v := range x {
			b = le.AppendUint64(b, v)
		}
	} else {
		b = append(b, s.b...)
	}
	return le.AppendUint32(b, crc32.ChecksumIEEE(b))
}
func readPath(b []byte, y []uint64) bool { return (&stream{}).read(b, y) }
func (s *stream) read(b []byte, y []uint64) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	n := len(y)
	if len(b) < 14 || (b[0] < 0xA3 || b[0] > 0xA5) || n < 1 || n > limit || int(le.Uint16(b[2:])) != n || le.Uint32(b[len(b)-4:]) != crc32.ChecksumIEEE(b[:len(b)-4]) {
		return false
	}
	p := b[10 : len(b)-4]
	if b[1] == 0 {
		if len(p) != 8*n {
			return false
		}
		for i := range y {
			y[i] = le.Uint64(p[8*i:])
		}
		return true
	}
	k, d, r := int(le.Uint16(b[4:])), int(le.Uint16(b[6:])), int(le.Uint16(b[8:]))
	if b[1] != 1 || k < 1 || d > k || k > r || r > n || k == 1 && r != 1 {
		return false
	}
	a := support{ids: make([]uint64, k), a: d, cut: make([]uint64, r-1), freq: make([]int, k), order: make([]int, r)}
	s.mode = b[0]
	s.b = p
	s.reading = true
	s.path(&a, n)
	must((s.pos+7)/8 == len(p))
	if s.pos%8 != 0 {
		must(s.word(0, 8-s.pos%8) == 0)
	}
	for i := range a.ids[:d] {
		a.ids[i] = value(a.ids[i])
	}
	start := 0
	for i, j := range a.order {
		end := n
		if i < r-1 {
			end = int(a.cut[i]) + 1
		}
		v := a.ids[j]
		if start > 0 && y[start-1] == v {
			return false
		}
		for t := start; t < end; t++ {
			y[t] = v
		}
		start = end
	}
	return true
}
