//go:build ignore

package main

// Integer_batch static width coder, factored to take signed symbols.
import (
	"encoding/binary"
	"math/bits"
)

func pack(s *scratch, b []byte, seq []int32, bill *cost) []byte {
	var h [32]uint32
	n := len(seq)
	var acc uint64
	var used uint
	off := len(b)
	for i, d := range seq {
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
	bill.Low += len(b) - off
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
	bill.ANS += j + 4
	off = len(b)
	for _, f := range h {
		if f > 0 {
			b = le.AppendUint16(b, uint16(f))
		}
	}
	b = le.AppendUint32(b, bitmap)
	bill.Table += len(b) - off
	return b
}
func unpack(p []byte, out []int32) bool {
	if len(p) < 8 {
		return false
	}
	n := len(out)
	end := len(p) - 4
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
		out[i] = int32(z>>1) ^ -int32(z&1)
	}
	return pos == end && state == low && acc == 0
}
func correct(out []uint64, keys *[limit]uint16, side []byte, mode byte) bool {
	n := len(out)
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
