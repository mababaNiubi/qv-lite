//go:build ignore

package main

import (
	"encoding/binary"
	"math"
	"math/bits"
)

const jointFlag = 64

// Absolute position is the sum of a predicted level center and a small signed offset.
// Each occupied pair is given one code. The masks are also the inverse dictionary.
func (w *worker) joint(b []byte, n int, mode byte, bill cost, step uint32, span int64, k int, set *[100]byte) ([]byte, cost, bool) {
	inv := float64(unit) / float64(step)
	levels := int(float64(span)*inv+0.5) + 1
	if levels < 2 {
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
	useMask := levels <= n/4
	var occ [256]byte
	var floor, ceiling int32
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
	var prior int64
	var h1, h2 [32]uint32
	var l1, l2 int
	total := 0
	for i, t := range q {
		a := int32(float64(t)*inv + 0.5)
		e := int32(t - project(a, step))
		floor = min(floor, e)
		ceiling = max(ceiling, e)
		w.a[i] = a
		w.b[i] = e
		if useMask {
			occ[a] |= byte(1) << uint(e+4)
		}
		d0 := t - prior
		prior = t
		f := float64(d0) * inv
		ka := int32(f + math.Copysign(0.5, f))
		er := int32(d0 - project(ka, step))
		u1 := bits.Len32(uint32(ka<<1) ^ uint32(ka>>31))
		u2 := bits.Len32(uint32(er<<1) ^ uint32(er>>31))
		h1[u1]++
		h2[u2]++
		l1 += max(0, u1-1)
		l2 += max(0, u2-1)
		v := uint32(t)
		if k != 0 {
			v = v/100*uint32(k) + rank[v%100]
		}
		d := int32(v) - prev
		prev = int32(v)
		total += max(0, bits.Len32(uint32(d<<1)^uint32(d>>31))-1)
	}
	// A rectangular grid can encode every observed (ordinal,error) pair directly.
	radix := uint32(ceiling - floor + 1)
	cells := uint64(levels) * uint64(radix)
	width := uint(bits.Len64(cells - 1))
	payload := (n*int(width) + 7) / 8
	direct := 12 + payload
	if width > 30 {
		direct = 1 << 30
	}
	allow := min(bound+(total+7)/8, 6+lower(&h1, n, l1)+lower(&h2, n, l2), 12+8*n-len(b)-len(w.s.side))
	var codes [2048]uint16
	useMask = useMask && floor >= -4 && ceiling <= 3
	if useMask {
		count := 0
		for a, mask := range occ[:levels] {
			for mask != 0 {
				r := bits.TrailingZeros8(mask)
				codes[a*8+r] = uint16(count)
				count++
				mask &= mask - 1
			}
		}
		maskWidth := uint(bits.Len(uint(count - 1)))
		maskPayload := (n*int(maskWidth) + 7) / 8
		useMask = count >= 2 && count <= n/2 && 5+levels+maskPayload < direct
		if useMask {
			width = maskWidth
			payload = maskPayload
			direct = 5 + levels + payload
		}
	}
	if direct >= allow {
		return b, bill, false
	}
	var acc uint64
	var used uint
	b = le.AppendUint32(b, step)
	if useMask {
		b = append(b, byte(levels-1))
		b = append(b, occ[:levels]...)
		bill.Grid += 5
		bill.Mask = levels
		for i, a := range w.a[:n] {
			acc |= uint64(codes[a*8+w.b[i]+4]) << used
			used += width
			if used >= 32 {
				b = le.AppendUint32(b, uint32(acc))
				acc >>= 32
				used -= 32
			}
		}
	} else {
		mode |= 128
		b = le.AppendUint32(b, uint32(floor))
		b = le.AppendUint32(b, radix)
		bill.Grid += 12
		for i, a := range w.a[:n] {
			acc |= uint64(a*int32(radix)+w.b[i]-floor) << used
			used += width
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

	bill.Low = payload
	bill.Repair = len(w.s.side)
	b = append(b, w.s.side...)
	return seal(b, n, mode|jointFlag, bill.Repair), bill, true
}
func decodeJoint(b []byte, out []uint64) bool {
	if len(b) < 12 {
		return false
	}
	if b[1]&128 != 0 {
		return decodeRect(b, out)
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

// At each rANS update floor(x/(256^r*f)) is at least 8192.
// Its log loss is <1/1024 bit. The terminal state costs <8 bits
// more than the initial state. Round each frequency contribution down.
var price = func() (a [1025]int) {
	for i := 1; i <= 1024; i++ {
		a[i] = int(math.Floor(1024*math.Log2(1024/float64(i)))) - 1
	}
	return
}()

func lower(h *[32]uint32, n, literals int) int {
	t, prev, count, units := 0, 0, 0, 0
	for _, f := range h {
		if f == 0 {
			continue
		}
		t += int(f)
		end := t * 1024 / n
		units += int(f) * price[end-prev]
		prev = end
		count++
	}
	return 8 + 2*count + (literals+7)/8 + max(0, units)/8192
}
func decodeRect(b []byte, out []uint64) bool {
	mode := b[1]
	n := len(out)
	end := len(b) - int(le.Uint16(b[6:]))
	if n < 256 || n > limit || end < 26 || mode & ^byte(128|jointFlag|plain|wide|predicted) != 0 || mode&(128|jointFlag|plain) != (128|jointFlag|plain) || b[0] != 1 || int(le.Uint16(b[2:])) != n || int(le.Uint16(b[4:])) != len(b) || crc(b) != le.Uint32(b[8:]) {
		return false
	}
	p := b[12:end]
	lo, m := binary.Varint(p)
	if m <= 0 {
		return false
	}
	p = p[m:]
	g, m := binary.Uvarint(p)
	if m <= 0 || g == 0 || m+12 > len(p) {
		return false
	}
	p = p[m:]
	step := le.Uint32(p)
	floor := int32(le.Uint32(p[4:]))
	radix := le.Uint32(p[8:])
	p = p[12:]
	if radix == 0 || step < 4*unit {
		return false
	}
	// n>=256 means payload length unambiguously determines the width.
	width := uint(8 * len(p) / n)
	if width == 0 || width > 30 || len(p) != (int(width)*n+7)/8 {
		return false
	}
	var keys [limit]uint16
	var acc uint64
	var used uint
	var j int
	for i := range out {
		for used < width {
			acc |= uint64(p[j]) << used
			used += 8
			j++
		}
		id := uint32(acc & ((1 << width) - 1))
		acc >>= width
		used -= width
		q := project(int32(id/radix), step) + int64(id%radix) + int64(floor)
		if q < 0 || q >= 1<<30 {
			return false
		}
		t := lo + q*int64(g)
		out[i] = restore(t, mode)
		if mode&predicted != 0 {
			keys[i] = repairIndex(t, out[i])
		}
	}
	return acc == 0 && correct(out, &keys, b[end:], mode)
}
