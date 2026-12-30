package columncodec

import (
	"encoding/binary"
	"math"
)

func readFrameTicks(r *reader, dst []uint64) {
	readFrameWindow(r, dst, 0, len(dst))
}

func readFrameWindow(r *reader, dst []uint64, lo, hi int) {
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
	// Even with an empty interval the layout body must be consumed and checked.
	if lo == hi {
		lo, hi = 0, 0
	}
	scale := math.Pow10(int(places))
	word := func(q uint64) uint64 { return math.Float64bits(float64(int64(q)) / scale) }
	if lo == 0 && hi > 0 {
		dst[0] = word(q)
	}
	switch layout {
	case frameSet:
		readTickSet(r, dst, lo, hi, q, scale)
	case frameStride:
		step := unzigzag(r.uvarint())
		for i := max(1, lo); i < hi; i++ {
			dst[i] = word(q + uint64(i)*step)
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
		for i := 0; i < hi-1; i++ {
			q += step * uint64(data[i/8]>>(i%8)&1)
			if i+1 >= lo {
				dst[i+1] = word(q)
			}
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
		for i := 1; i < hi; i++ {
			if i == next {
				q += step
				next += gap
			}
			if i >= lo {
				dst[i] = word(q)
			}
		}
	case frameDelta8:
		data := r.take(len(dst) - 1)
		if r.bad {
			return
		}
		for i := 1; i < lo; i++ {
			q += unzigzag(uint64(data[i-1]))
		}
		for i := max(lo, 1); i < hi; i++ {
			q += unzigzag(uint64(data[i-1]))
			dst[i] = word(q)
		}
	case frameOffset8:
		data := r.take(len(dst))
		if r.bad {
			return
		}
		for i := lo; i < hi; i++ {
			dst[i] = word(q + uint64(data[i]))
		}
	case frameOffset16:
		data := r.take(2 * len(dst))
		if r.bad {
			return
		}
		for i := lo; i < hi; i++ {
			dst[i] = word(q + uint64(binary.LittleEndian.Uint16(data[i*2:])))
		}
	default:
		r.bad = true
	}
}
