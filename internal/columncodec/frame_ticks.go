package columncodec

import (
	"encoding/binary"
	"math"
	"slices"
)

// The surrounding frame compresses repeated bytes across many columns.
// Keep the common tick layouts aligned and give the first tick a varint.
const (
	frameStride byte = iota
	frameUpBits
	frameDownBits
	frameDelta8
	frameOffset8
	frameOffset16
)

func frameTickHeader(dst []byte, places, layout byte, first int64) []byte {
	dst = append(dst, byte(frameTicks), places, layout)
	return binary.AppendVarint(dst, first)
}

func (e *Encoder) appendFramedFloats(dst []byte, words []uint64, o Options) ([]byte, bool) {
	if o.Decimal {
		return e.appendFrameTicks(dst, words, o.Places)
	}
	if len(words) < 4 {
		return dst, false
	}
	places, widened, ok := frameScale(words)
	if !ok {
		return dst, false
	}
	if widened {
		return e.appendBinary32Decimal(dst, words, places)
	}
	return e.appendFrameTicks(dst, words, places)
}

func (e *Encoder) appendFrameTicks(dst []byte, words []uint64, places byte) ([]byte, bool) {
	// appendWords has already handled constant and empty tiles.
	scale := math.Pow10(int(places))
	first, ok := exactFrameTick(words[0], scale)
	if !ok {
		return dst, false
	}
	second, ok := exactFrameTick(words[1], scale)
	if !ok {
		return dst, false
	}
	step := second - first
	if matchesTickStride(words, first, step, scale) {
		out := frameTickHeader(dst, places, frameStride, int64(first))
		out = binary.AppendVarint(out, int64(step))
		return keepOrRaw(dst, out, words), true
	}

	e.values = slices.Grow(e.values[:0], len(words))[:len(words)]
	values := e.values
	values[0], values[1] = first, second
	span, ok := fillFrameTicks(values, words, scale)
	if !ok {
		return dst, false
	}
	if sparse, ok := e.appendTickChanges(dst, values, places, true); ok {
		return sparse, true
	}
	switch {
	case span.minStep >= 0 && span.maxStep <= 1:
		return appendFrameSteps(dst, places, frameUpBits, values), true
	case span.minStep >= -1 && span.maxStep <= 0:
		return appendFrameSteps(dst, places, frameDownBits, values), true
	case span.minStep >= math.MinInt8 && span.maxStep <= math.MaxInt8:
		out := frameTickHeader(dst, places, frameDelta8, int64(first))
		out = slices.Grow(out, len(values)-1)
		for i, q := range values[1:] {
			out = append(out, byte(zigzag(q-values[i])))
		}
		return out, true
	case span.high-span.low <= math.MaxUint16:
		return appendFrameOffsets(dst, places, span, values), true
	default:
		e.patches = e.patches[:0]
		out := e.appendTickPrediction(dst, values, places, 0, false)
		return keepOrRaw(dst, out, words), true
	}
}

func appendFrameSteps(dst []byte, places, layout byte, values []uint64) []byte {
	dst = frameTickHeader(dst, places, layout, int64(values[0]))
	start := len(dst)
	dst = append(dst, make([]byte, (len(values)-1+7)/8)...)
	for i, q := range values[1:] {
		dst[start+i/8] |= byte((q-values[i])&1) << (i % 8)
	}
	return dst
}

func appendFrameOffsets(dst []byte, places byte, span frameTickRange, values []uint64) []byte {
	width, layout := 2, frameOffset16
	if span.high-span.low <= math.MaxUint8 {
		width, layout = 1, frameOffset8
	}
	base := span.low
	if base >= 0 && span.high < 1<<(width*8) {
		base = 0 // Align equal readings across tiles for the frame compressor.
	}
	dst = frameTickHeader(dst, places, layout, base)
	dst = slices.Grow(dst, width*len(values))
	if width == 1 {
		for _, q := range values {
			dst = append(dst, byte(q-uint64(base)))
		}
	} else {
		for _, q := range values {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(q-uint64(base)))
		}
	}
	return dst
}

func readFrameTicks(r *reader, dst []uint64) {
	places, layout := r.byte(), r.byte()
	q := unzigzag(r.uvarint())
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
