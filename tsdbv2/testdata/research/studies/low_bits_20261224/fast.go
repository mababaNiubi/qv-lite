//go:build ignore

package main

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

func quick(q []int64) uint32 {
	var v [40]int32
	for i := range v {
		v[i] = int32(q[(i*len(q)+len(q)/2)/40])
	}
	slices.Sort(v[:])
	var gaps [39]int32
	count := 0
	for i, x := range v[1:] {
		g := x - v[i]
		if g > 0 {
			gaps[count] = g
			count++
		}
	}
	if count < 6 {
		return 0
	}
	d := gaps[:count]
	slices.Sort(d)
	// Find the first repeated spacings; check that most other gaps are multiples.
	var step float64
	for i, g := range d {
		if g < 5 || g >= 1<<18 {
			continue
		}
		j := i + 1
		for j < count && d[j]-g <= max(1, g/100) {
			j++
		}
		if j-i >= max(2, count/24) {
			step = 0.5 * float64(g+d[j-1])
			break
		}
	}
	if step == 0 {
		return 0
	}
	for pass := 0; pass < 2; pass++ {
		var xy, xx float64
		ok := 0
		inv := 1 / step
		for _, g := range d {
			k := float64(int64(float64(g)*inv + 0.5))
			if k > 0 && math.Abs(k*step-float64(g)) <= max(1.1, step*0.075) {
				ok++
				xy += k * float64(g)
				xx += k * k
			}
		}
		if ok*3 < 2*count {
			return 0
		}
		step = xy / xx
	}
	if step < 4 || step >= 1<<18-1 {
		return 0
	}
	// Sorted subsample intervals can be sampling artifacts. Require a real
	// adjacent transition at a sampled position that can cross a level.
	result := uint32(step*unit + 0.5)
	for i := range v {
		j := (i*len(q) + len(q)/2) / len(v)
		if abs64(q[j]-q[j-1])*(2*unit) >= int64(result) {
			return result
		}
	}
	return 0
}
func (wk *worker) fast(b []byte, x []uint64, useRank bool) ([]byte, cost) {
	s := &wk.s
	n := len(x)
	if n == 0 || n > limit {
		panic("length")
	}
	b = append(b[:0], make([]byte, 12)...)
	bill := cost{Head: 12}
	same := true
	for _, v := range x[1:] {
		if v != x[0] {
			same = false
			break
		}
	}
	if same {
		bill.Grid = 8
		return seal(le.AppendUint64(b, x[0]), n, constant, 0), bill
	}
	mode := byte(plain)
	// Probe at most 16 rows. Switch only on a verified improvement.
	score := 0
	for j := 0; j < min(n, 16); j++ {
		w := x[j*n/min(n, 16)]
		v := math.Float64frombits(w)
		t := int64(math.Round(v * 10000))
		if restore(t, 0) == w {
			score--
		}
		if restore(t, wide) == w {
			score++
		}
	}
	if score > 0 {
		mode |= wide
	}
	s.side = s.side[:0]
	last := -1
	lo, hi := int64(1<<52), int64(-1<<52)
	for i, w := range x {
		v := math.Float64frombits(w) * 10000
		var t int64
		if v > -0x1p52 && v < 0x1p52 {
			t = int64(v + math.Copysign(0.5, v))
			if math.Abs(v) < 0.5 {
				t = 0
			}
		}
		s.q[i] = t
		lo = min(lo, t)
		hi = max(hi, t)
		ref := restore(t, mode)
		if ref != w {
			s.side = binary.AppendUvarint(s.side, uint64(i-last))
			s.side = binary.AppendVarint(s.side, int64(w-ref))
			last = i
			if len(s.side) >= 8*n {
				return raw(b, x)
			}
		}
	}
	if s.predict && len(s.side) > n/2 {
		// Same signed tick suffix and exponent modulo four share one correction.
		var prev [400]uint64
		s.alt = s.alt[:0]
		last = -1
		for i, w := range x {
			t := s.q[i]
			ref := restore(t, mode)
			idx := repairIndex(t, ref)
			err := w - ref
			if err != prev[idx] {
				s.alt = binary.AppendUvarint(s.alt, uint64(i-last))
				s.alt = binary.AppendVarint(s.alt, int64(err-prev[idx]))
				last = i
				prev[idx] = err
			}
		}
		if len(s.alt) < len(s.side) {
			mode |= predicted
			s.side, s.alt = s.alt, s.side
		}
	}
	g := int64(0)
	for _, v := range s.q[:n] {
		g = gcd(g, v-lo)
		if g == 1 {
			break
		}
	}
	if g == 0 {
		g = 1
	}
	if (hi-lo)/g >= 1<<30 {
		return raw(b, x)
	}
	b = binary.AppendVarint(b, lo)
	b = binary.AppendUvarint(b, uint64(g))
	bill.Grid = len(b) - 12
	var set [100]byte
	var mask [13]byte
	k := 0
	for i, t := range s.q[:n] {
		q := t - lo
		if g != 1 {
			q /= g
		}
		s.q[i] = q
		if useRank && n >= 128 {
			r := uint32(q) % 100
			if set[r] == 0 {
				set[r] = 1
				k++
			}
		}
	}
	if n >= 256 && (hi-lo)/g >= 128 {
		// Discard weak candidates: ordinals must shrink at least fourfold after current tail ranking.
		density := k
		if k == 0 || k > 64 {
			density = 100
		}
		if step := quick(s.q[:n]); uint64(step)*uint64(density) >= 400*unit {
			wk.tried = true
			cut := len(b)
			t := b
			t = le.AppendUint32(t, step)
			t = le.AppendUint16(t, 0)
			z := cost{Head: 12, Grid: bill.Grid + 6, Repair: len(s.side)}
			var prev int64
			inv := float64(unit) / float64(step)
			for i, v := range s.q[:n] {
				d := v - prev
				prev = v
				u := float64(d) * inv
				a := int32(u + math.Copysign(0.5, u))
				wk.a[i] = a
				wk.b[i] = int32(d - project(a, step))
			}
			t = pack(s, t, wk.a[:n], &z)
			le.PutUint16(t[cut+4:], uint16(len(t)-cut-6))
			t = pack(s, t, wk.b[:n], &z)
			// Cheap strict lower bound: baseline needs its literal bits, mask, bitmap, at least one class and state.
			var rank [100]uint32
			extra := 10
			if k > 0 && k <= 64 {
				extra += 13
				j := uint32(0)
				for i, v := range set {
					rank[i] = j
					j += uint32(v)
				}
			} else {
				k = 0
			}
			var prior int32
			total := 0
			for _, q := range s.q[:n] {
				v := uint32(q)
				if k != 0 {
					v = v/100*uint32(k) + rank[v%100]
				}
				d := int32(v) - prior
				prior = int32(v)
				total += max(0, bits.Len32(uint32(d<<1)^uint32(d>>31))-1)
			}
			if len(t) < cut+extra+(total+7)/8 && len(t)+len(s.side) < 12+8*n {
				return seal(append(t, s.side...), n, mode|stepFlag, len(s.side)), z
			}
			b = t[:cut]
		}
	}
	if k > 0 && k <= 64 {
		mode |= ranked
		j := byte(0)
		for r, yes := range set {
			if yes != 0 {
				mask[r/8] |= 1 << (r % 8)
				set[r] = j
				j++
			}
		}
		b = append(b, mask[:]...)
		bill.Mask = 13
	} else {
		k = 0
	}
	var h [32]uint32
	var prev int32
	var acc uint64
	var used uint
	off := len(b)
	for i, t := range s.q[:n] {
		q := int32(t)
		if k != 0 {
			v := uint32(q)
			q = int32((v/100)*uint32(k) + uint32(set[v%100]))
		}
		d := q - prev
		prev = q
		z := uint32(d<<1) ^ uint32(d>>31)
		w := bits.Len32(z)
		h[w]++
		s.widths[i] = byte(w)
		if w > 1 {
			acc |= uint64(z^(1<<(w-1))) << used
			used += uint(w - 1)
			if used >= 32 {
				b = le.AppendUint32(b, uint32(acc))
				acc >>= 32
				used -= 32
			}
		}
	}
	for used > 0 {
		b = append(b, byte(acc))
		acc >>= 8
		if used <= 8 {
			break
		}
		used -= 8
	}
	bill.Low = len(b) - off
	// Trailer is read backwards from the known end of the arithmetic stream.
	var bitmap uint32
	for w, f := range h {
		if f != 0 {
			bitmap |= 1 << w
		}
	}
	dist := normalize(&h, n)
	var invFreq [32]uint64
	for i, f := range dist.freq {
		if f != 0 {
			invFreq[i] = ((1<<42)-1)/uint64(f) + 1
		}
	}
	state := uint32(low)
	j := 0
	for i := n - 1; i >= 0; i-- {
		w := s.widths[i]
		f := dist.freq[w]
		for state >= f<<21 {
			s.stack[j] = byte(state)
			j++
			state >>= 8
		}
		// State < f*2^21, so the product fits uint64. Rounding up adds
		// < 2^-11 to state/f, below the smallest possible gap 1/1024.
		div := uint32(uint64(state) * invFreq[w] >> 42)
		state = (div << 10) + (state - div*f) + dist.start[w]
	}
	b = append(b, s.stack[:j]...)
	b = le.AppendUint32(b, state)
	bill.ANS = j + 4
	off = len(b)
	for _, f := range h {
		if f > 0 {
			b = le.AppendUint16(b, uint16(f))
		}
	}
	b = le.AppendUint32(b, bitmap)
	bill.Table = len(b) - off
	bill.Repair = len(s.side)
	b = append(b, s.side...)
	if len(b) >= 12+8*n {
		return raw(b, x)
	}
	return seal(b, n, mode, bill.Repair), bill
}
