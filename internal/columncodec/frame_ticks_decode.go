package columncodec

import (
	"encoding/binary"
	"math"
)

func readFrameTicks(r *reader, dst []uint64) {
	places, layout := r.byte(), r.byte()
	var q uint64
	if layout&frameNarrowBase != 0 {
		layout &^= frameNarrowBase
		data := r.take(2)
		if r.bad || layout == frameOffset8 || layout == frameOffset16 {
			r.bad = true
			return
		}
		q = uint64(int64(int16(binary.LittleEndian.Uint16(data))))
	} else {
		q = unzigzag(r.uvarint())
	}
	if r.bad || places > 19 || len(dst) < 2 {
		r.bad = true
		return
	}
	scale := math.Pow10(int(places))
	word := func(q uint64) uint64 { return math.Float64bits(float64(int64(q)) / scale) }
	dst[0] = word(q)
	switch layout {
	case frameStride:
		step := unzigzag(r.uvarint())
		for i := 1; i < len(dst); i++ {
			q += step
			dst[i] = word(q)
		}
	case frameUpBits, frameDownBits:
		n := len(dst) - 1
		data := r.take((n + 7) / 8)
		if r.bad || !validBitmap(data, n) {
			r.bad = true
			return
		}
		step := uint64(1)
		if layout == frameDownBits {
			step = ^uint64(0)
		}
		for i := range n {
			q += step * uint64(data[i/8]>>(i%8)&1)
			dst[i+1] = word(q)
		}
	case framePeriodicUp, framePeriodicDown:
		next, gap := r.count(len(dst)-1), r.count(len(dst)-1)
		if r.bad || next == 0 || gap == 0 || gap > len(dst)-1-next {
			r.bad = true
			return
		}
		step := uint64(1)
		if layout == framePeriodicDown {
			step = ^uint64(0)
		}
		for i := 1; i < len(dst); i++ {
			if i == next {
				q += step
				next += gap
			}
			dst[i] = word(q)
		}
	case frameDelta8:
		data := r.take(len(dst) - 1)
		for i, delta := range data {
			q += unzigzag(uint64(delta))
			dst[i+1] = word(q)
		}
	case frameOffset8:
		for i, offset := range r.take(len(dst)) {
			dst[i] = word(q + uint64(offset))
		}
	case frameOffset16:
		data := r.take(2 * len(dst))
		if r.bad {
			return
		}
		for i := range dst {
			dst[i] = word(q + uint64(binary.LittleEndian.Uint16(data[i*2:])))
		}
	default:
		r.bad = true
	}
}
