//go:build ignore

package main

import (
	"encoding/binary"
	"math/bits"
)

const jointFlag = 64

// Absolute position is the sum of a predicted level center and a small signed offset.
// Each occupied pair is given one code. The masks are also the inverse dictionary.
func (w *worker) joint(b []byte, n int, mode byte, bill cost, step uint32, span int64, k int, set *[100]byte) ([]byte, cost, bool) {
	inv := float64(unit) / float64(step)
	levels := int(float64(span)*inv+0.5) + 1
	if levels > n/4 || levels < 2 {
		return b, bill, false
	}
	q := w.s.q[:n]
	// Fixed bit codes require movement across the range, not just many plateaus.
	var travel int64
	for j := range 40 {
		i := (j*n + n/2) / 40
		travel += abs64(q[i] - q[i-1])
	}
	if travel < 8*span {
		return b, bill, false
	}
	var occ [256]byte
	var rank [100]uint32
	bound := 10
	if k > 0 && k <= 64 {
		bound += 13
		var j uint32
		for i, v := range set {
			rank[i] = j
			j += uint32(v)
		}
	} else {
		k = 0
	}
	var prev int32
	total := 0
	for i, t := range q {
		a := int32(float64(t)*inv + 0.5)
		e := uint32(t - project(a, step) + 4)
		if e >= 8 {
			return b, bill, false
		}
		occ[a] |= 1 << e
		w.a[i] = a<<3 | int32(e)
		v := uint32(t)
		if k != 0 {
			v = v/100*uint32(k) + rank[v%100]
		}
		d := int32(v) - prev
		prev = int32(v)
		total += max(0, bits.Len32(uint32(d<<1)^uint32(d>>31))-1)
	}
	var codes [2048]uint16
	count := 0
	for a, mask := range occ[:levels] {
		for mask != 0 {
			r := bits.TrailingZeros8(mask)
			codes[a*8+r] = uint16(count)
			count++
			mask &= mask - 1
		}
	}
	width := uint(bits.Len(uint(count - 1)))
	payload := (n*int(width) + 7) / 8
	if len(b)+5+levels+payload+len(w.s.side) >= 12+8*n || count < 2 || count > n/2 || 5+levels+payload >= bound+(total+7)/8 {
		return b, bill, false
	}
	b = le.AppendUint32(b, step)
	b = append(b, byte(levels-1))
	b = append(b, occ[:levels]...)
	var acc uint64
	var used uint
	for _, a := range w.a[:n] {
		acc |= uint64(codes[a]) << used
		used += width
		if used >= 32 {
			b = le.AppendUint32(b, uint32(acc))
			acc >>= 32
			used -= 32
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
	bill.Grid += 5
	bill.Mask = levels
	bill.Low = payload
	bill.Repair = len(w.s.side)
	b = append(b, w.s.side...)
	return seal(b, n, mode|jointFlag, bill.Repair), bill, true
}
func decodeJoint(b []byte, out []uint64) bool {
	if len(b) < 12 {
		return false
	}
	if b[1]&jointFlag == 0 {
		return restoreBlock(b, out)
	}
	n := len(out)
	mode := b[1]
	end := len(b) - int(le.Uint16(b[6:]))
	if n < 256 || n > limit || end < 20 || mode & ^byte(jointFlag|plain|wide|predicted) != 0 || mode&plain == 0 || b[0] != 1 || int(le.Uint16(b[2:])) != n || int(le.Uint16(b[4:])) != len(b) || crc(b) != le.Uint32(b[8:]) {
		return false
	}
	p := b[12:end]
	lo, m := binary.Varint(p)
	if m <= 0 {
		return false
	}
	p = p[m:]
	g, m := binary.Uvarint(p)
	if m <= 0 || g == 0 || m+5 > len(p) {
		return false
	}
	p = p[m:]
	step := le.Uint32(p)
	levels := int(p[4]) + 1
	p = p[5:]
	if levels > len(p) || levels > n/4 || step < 4*unit {
		return false
	}
	var dict [512]uint64
	var keys [limit]uint16
	var idx [512]uint16
	count := 0
	for a, mask := range p[:levels] {
		for mask != 0 {
			if count >= n/2 {
				return false
			}
			q := project(int32(a), step) + int64(bits.TrailingZeros8(mask)) - 4
			if q < 0 || q >= 1<<30 {
				return false
			}
			t := lo + q*int64(g)
			dict[count] = restore(t, mode)
			idx[count] = repairIndex(t, dict[count])
			count++
			mask &= mask - 1
		}
	}
	if count < 2 {
		return false
	}
	width := uint(bits.Len(uint(count - 1)))
	p = p[levels:]
	if len(p) != (n*int(width)+7)/8 {
		return false
	}
	var acc uint32
	var used uint
	var j int
	for i := range out {
		for used < width {
			acc |= uint32(p[j]) << used
			used += 8
			j++
		}
		id := acc & ((1 << width) - 1)
		acc >>= width
		used -= width
		if id >= uint32(count) {
			return false
		}
		out[i] = dict[id]
		keys[i] = idx[id]
	}
	return acc == 0 && correct(out, &keys, b[end:], mode)
}
