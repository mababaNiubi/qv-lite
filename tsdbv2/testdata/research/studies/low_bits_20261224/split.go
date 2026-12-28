//go:build ignore

package main

import (
	"encoding/binary"
	"math"
	"slices"
)

const stepFlag = 32
const unit = 1 << 14

type worker struct {
	s     scratch
	a, b  [limit]int32
	tmp   []byte
	tried bool
}

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}
func infer(q []int64) uint32 {
	var v [64]int32
	for i := range v {
		v[i] = int32(q[(i*len(q)+len(q)/2)/64])
	}
	slices.Sort(v[:])
	var gaps [63]int32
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
	return uint32(step*unit + 0.5)
}
func project(k int32, step uint32) int64 { return (int64(k)*int64(step) + unit/2) >> 14 }
func (w *worker) try(b []byte, c cost, n int) ([]byte, cost, uint32) {
	if n < 256 || c.Low < n/2 || b[1] == 0 || b[1] == constant {
		return b, c, 0
	}
	step := infer(w.s.q[:n])
	if step == 0 {
		return b, c, 0
	}
	inv := float64(unit) / float64(step)
	prev := int64(0)
	for j, t := range w.s.q[:n] {
		d := t - prev
		prev = t
		k := int32(math.Round(float64(d) * inv))
		w.a[j] = k
		w.b[j] = int32(d - project(k, step))
	}
	cut := 12 + c.Grid
	alt := append(w.tmp[:0], b[:cut]...)
	alt = le.AppendUint32(alt, step)
	alt = le.AppendUint16(alt, 0)
	z := cost{Head: 12, Grid: c.Grid + 6, Repair: c.Repair}
	alt = pack(&w.s, alt, w.a[:n], &z)
	le.PutUint16(alt[cut+4:], uint16(len(alt)-cut-6))
	alt = pack(&w.s, alt, w.b[:n], &z)
	w.tmp = alt
	if len(alt)+z.Repair >= len(b) {
		return b, c, step
	}
	mode := b[1]&^ranked | stepFlag
	copy(b, alt)
	end := len(alt) + z.Repair
	copy(b[len(alt):], b[len(b)-z.Repair:])
	return seal(b[:end], n, mode, z.Repair), z, step
}
func restoreBlock(b []byte, out []uint64) bool {
	if len(b) < 12 {
		return false
	}
	mode := b[1]
	if mode&stepFlag == 0 {
		return decode(b, out)
	}
	n := len(out)
	end := len(b) - int(le.Uint16(b[6:]))
	if n < 1 || n > limit || b[0] != 1 || int(le.Uint16(b[2:])) != n || int(le.Uint16(b[4:])) != len(b) || crc(b) != le.Uint32(b[8:]) || end < 20 {
		return false
	}
	side := b[end:]
	p := b[12:end]
	lo, m := binary.Varint(p)
	if m <= 0 {
		return false
	}
	p = p[m:]
	g, m := binary.Uvarint(p)
	if m <= 0 || g == 0 || m+6 > len(p) {
		return false
	}
	p = p[m:]
	step := le.Uint32(p)
	j := int(le.Uint16(p[4:]))
	p = p[6:]
	if step < unit*4 || j > len(p) {
		return false
	}
	var a, e [limit]int32
	if !unpack(p[:j], a[:n]) || !unpack(p[j:], e[:n]) {
		return false
	}
	var q int64
	var keys [limit]uint16
	for i := range out {
		q += project(a[i], step) + int64(e[i])
		if q < 0 || q >= 1<<30 {
			return false
		}
		t := lo + q*int64(g)
		out[i] = restore(t, mode)
		if mode&predicted != 0 {
			keys[i] = repairIndex(t, out[i])
		}
	}
	return correct(out, &keys, side, mode)
}
