package main

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

var le = binary.LittleEndian

const limit = 1024
const low = 1 << 23
const (
	plain     = 1
	ranked    = 2
	wide      = 4
	constant  = 8
	predicted = 16
)

type scratch struct {
	q       [limit]int64
	widths  [limit]byte
	stack   [limit * 2]byte
	side    []byte
	alt     []byte
	predict bool
}
type cost struct{ Head, Grid, Mask, Table, ANS, Low, Repair, Raw int }
type dist struct{ freq, start [32]uint32 }

func normalize(h *[32]uint32, n int) (d dist) {
	var c, u uint32
	for j, f := range h {
		if f == 0 {
			continue
		}
		d.start[j] = u
		c += f
		u = c * 1024 / uint32(n)
		d.freq[j] = u - d.start[j]
	}
	return
}
func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
func restore(t int64, mode byte) uint64 {
	v := float64(t) / 10000
	if mode&wide != 0 {
		v = float64(float32(v))
	}
	return math.Float64bits(v)
}
func crc(b []byte) uint32 { return crc32.Update(crc32.ChecksumIEEE(b[:8]), crc32.IEEETable, b[12:]) }
func seal(b []byte, n int, mode byte, repair int) []byte {
	b[0] = 1
	b[1] = mode
	le.PutUint16(b[2:], uint16(n))
	le.PutUint16(b[4:], uint16(len(b)))
	le.PutUint16(b[6:], uint16(repair))
	le.PutUint32(b[8:], crc(b))
	return b
}
func raw(b []byte, x []uint64) ([]byte, cost) {
	b = b[:12]
	for _, w := range x {
		b = le.AppendUint64(b, w)
	}
	return seal(b, len(x), 0, 0), cost{Head: 12, Raw: len(x) * 8}
}
func (s *scratch) encode(b []byte, x []uint64, useRank bool) ([]byte, cost) {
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
			t = int64(math.Round(v))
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
		div := state / f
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
func decode(b []byte, out []uint64) bool {
	if len(b) < 12 || int(le.Uint16(b[4:])) != len(b) || b[0] != 1 || crc(b) != le.Uint32(b[8:]) {
		return false
	}
	n := int(le.Uint16(b[2:]))
	mode := b[1]
	if n != len(out) || n < 1 || n > limit {
		return false
	}
	end := len(b) - int(le.Uint16(b[6:]))
	if end < 12 {
		return false
	}
	side := b[end:]
	p := b[12:end]
	if mode == 0 || mode == constant {
		if len(side) > 0 || len(p) != 8 && mode == constant || mode == 0 && len(p) != 8*n {
			return false
		}
		for j := range out {
			out[j] = le.Uint64(p)
			if mode == 0 {
				p = p[8:]
			}
		}
		return true
	}
	if mode&plain == 0 || mode & ^byte(plain|wide|ranked|predicted) != 0 {
		return false
	}
	lo, m := binary.Varint(p)
	if m <= 0 {
		return false
	}
	p = p[m:]
	g, m := binary.Uvarint(p)
	if m <= 0 || g == 0 {
		return false
	}
	p = p[m:]
	var tails [100]uint32
	var k uint32
	if mode&ranked != 0 {
		if len(p) < 13 {
			return false
		}
		for i := range 100 {
			if p[i/8]&(1<<(i%8)) != 0 {
				tails[k] = uint32(i)
				k++
			}
		}
		if k == 0 {
			return false
		}
		p = p[13:]
	}
	if len(p) < 8 {
		return false
	}
	end = len(p) - 4
	mask := le.Uint32(p[end:])
	var h [32]uint32
	total := 0
	for i := 31; i >= 0; i-- {
		if mask&(1<<i) != 0 {
			end -= 2
			if end < 4 {
				return false
			}
			f := le.Uint16(p[end:])
			if f == 0 {
				return false
			}
			h[i] = uint32(f)
			total += int(f)
		}
	}
	if total != n {
		return false
	}
	dist := normalize(&h, n)
	var lut [1024]byte
	for i, f := range dist.freq {
		for j := range f {
			lut[dist.start[i]+j] = byte(i)
		}
	}
	end -= 4
	state := le.Uint32(p[end:])
	if state < low || state >= low<<8 {
		return false
	}
	var keys [limit]uint16
	var q int32
	var used uint
	var acc uint64
	pos := 0
	for i := range out {
		r := state & 1023
		w := lut[r]
		state = dist.freq[w]*(state>>10) + r - dist.start[w]
		for state < low {
			end--
			if end < pos {
				return false
			}
			state = state<<8 | uint32(p[end])
		}
		var z uint32
		if w > 0 {
			size := uint(w - 1)
			for used < size {
				if pos >= end {
					return false
				}
				acc |= uint64(p[pos]) << used
				pos++
				used += 8
			}
			top := uint32(1) << size
			z = top | uint32(acc)&(top-1)
			acc >>= size
			used -= size
		}
		q += int32(z>>1) ^ -int32(z&1)
		if q < 0 {
			return false
		}
		v := uint32(q)
		if k > 0 {
			v = (v/k)*100 + tails[v%k]
		}
		t := lo + int64(v)*int64(g)
		out[i] = restore(t, mode)
		if mode&predicted != 0 {
			keys[i] = repairIndex(t, out[i])
		}
	}
	if pos != end || state != low || acc != 0 {
		return false
	}
	last := -1
	var prev [400]uint64
	for len(side) > 0 {
		gap, m := binary.Uvarint(side)
		if m <= 0 || gap == 0 || gap > uint64(n) {
			return false
		}
		side = side[m:]
		v, m := binary.Varint(side)
		if m <= 0 {
			return false
		}
		side = side[m:]
		if mode&predicted != 0 {
			if last+int(gap) >= n {
				return false
			}
			for i := last + 1; i < last+int(gap); i++ {
				out[i] += prev[keys[i]]
			}
		}
		last += int(gap)
		if last >= n {
			return false
		}
		if mode&predicted != 0 {
			prev[keys[last]] += uint64(v)
			out[last] += prev[keys[last]]
		} else {
			out[last] += uint64(v)
		}
	}
	if mode&predicted != 0 {
		for i := last + 1; i < n; i++ {
			out[i] += prev[keys[i]]
		}
	}
	return true
}
func verify(b []byte, x, y []uint64) {
	if !decode(b, y) || !slices.Equal(x, y) {
		panic("round trip")
	}
}

func repairIndex(t int64, ref uint64) uint16 {
	return uint16((t%100+100)%100) + uint16((ref>>52)&3)*100
}
