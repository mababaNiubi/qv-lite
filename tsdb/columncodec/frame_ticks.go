package columncodec

import (
	"encoding/binary"
	"math"
	"slices"
)

const (
	frameStride byte = iota
	frameUpBits
	frameDownBits
	frameDelta8
	frameOffset8
	frameOffset16
	framePeriodicUp
	framePeriodicDown
)

const frameNarrowBase byte = 0x80

func frameTickHeader(dst []byte, places, layout byte, first int64) []byte {
	// Fixed-width first ticks align the step payloads of neighboring series.
	// Offset layouts already share a zero base whenever their range permits.
	if layout != frameOffset8 && layout != frameOffset16 && first >= math.MinInt16 && first <= math.MaxInt16 {
		dst = append(dst, byte(frameTicks), places, layout|frameNarrowBase)
		return binary.LittleEndian.AppendUint16(dst, uint16(first))
	}
	dst = append(dst, byte(frameTicks), places, layout)
	return binary.AppendVarint(dst, first)
}

// Keep short, unchanged decimal runs aligned with neighboring unit-step runs.
func appendShortFrameConstant(dst []byte, word uint64, rows int, o Options) ([]byte, bool) {
	if !o.Decimal || rows < 2 || rows > 16 {
		return dst, false
	}
	first, ok := exactFrameTick(word, math.Pow10(int(o.Places)))
	if !ok || int64(first) < math.MinInt16 || int64(first) > math.MaxInt16 {
		return dst, false
	}
	dst = frameTickHeader(dst, o.Places, frameUpBits, int64(first))
	return append(dst, make([]byte, (rows+6)/8)...), true
}

func (e *Encoder) appendFramedFloats(dst []byte, words []uint64, o Options) ([]byte, bool) {
	if o.Decimal {
		data, ok := e.appendFrameTicks(dst, words, o.Places)
		if ok {
			return data, true
		}
		// A decimal sensor may have rounded to Float32 before widening.
		// The same hint applies; the writer checks every promoted word.
		return e.appendBinary32Decimal(data, words, o.Places)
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

// A non-unit first step excludes both step bitmaps. Keep sparse runs
// ahead of the direct byte layout, as in the general selector.
func directByteSteps(step uint64, values []uint64) bool {
	return zigzag(step) <= math.MaxUint8 && (int64(step) < -1 || int64(step) > 1) && !fewSampledChanges(values)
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

	// At a jump retain the verified prefix as deltas
	// until the integer workspace is needed.
	var prefix []byte
	if directByteSteps(step, words) {
		out := frameTickHeader(dst, places, frameDelta8, int64(first))
		out = slices.Grow(out, len(words)-1)
		head := len(out)
		out = append(out, byte(zigzag(step)))
		prev := second
		for i := 2; i < len(words); i++ {
			q := prev
			if words[i] != words[i-1] {
				q, ok = exactFrameTick(words[i], scale)
				if !ok {
					return dst, false
				}
			}
			z := zigzag(q - prev)
			if z > math.MaxUint8 {
				prefix = out[head:]
				break
			}
			out = append(out, byte(z))
			prev = q
		}
		if prefix == nil {
			return out, true
		}
	}
	e.values = slices.Grow(e.values[:0], len(words))[:len(words)]
	values := e.values
	values[0], values[1] = first, second
	span, ok := fillFrameTicks(values, words, scale, prefix)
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
	default:
		out := e.appendIrregularTicks(dst, places, span, values)
		return keepOrRaw(dst, out, words), true
	}
}

func appendFrameSteps(dst []byte, places, layout byte, values []uint64) []byte {
	if len(values) >= 32 {
		if first, gap, ok := regularStepChanges(values); ok {
			periodic := framePeriodicUp
			if layout == frameDownBits {
				periodic = framePeriodicDown
			}
			dst = frameTickHeader(dst, places, periodic, int64(values[0]))
			dst = binary.AppendUvarint(dst, uint64(first))
			return binary.AppendUvarint(dst, uint64(gap))
		}
	}
	dst = frameTickHeader(dst, places, layout, int64(values[0]))
	start := len(dst)
	dst = append(dst, make([]byte, (len(values)-1+7)/8)...)
	for i, q := range values[1:] {
		dst[start+i/8] |= byte((q-values[i])&1) << (i % 8)
	}
	return dst
}

// Values are already verified to change by one tick in a single direction.
func regularStepChanges(values []uint64) (first, gap int, ok bool) {
	last := 0
	for i := 1; i < len(values); i++ {
		if values[i] == values[i-1] {
			continue
		}
		switch {
		case first == 0:
			first = i
		case gap == 0:
			gap = i - last
		case i-last != gap:
			return 0, 0, false
		}
		last = i
	}
	return first, gap, gap > 0 && last+gap >= len(values)
}

func offsetLayout(span frameTickRange) (int, byte, int64) {
	width, layout := 2, frameOffset16
	if span.high-span.low <= math.MaxUint8 {
		width, layout = 1, frameOffset8
	}
	base := span.low
	if base >= 0 && span.high < 1<<(width*8) {
		base = 0 // Align equal readings across tiles for the frame compressor.
	}
	return width, layout, base
}

func appendFrameOffsets(dst []byte, places byte, span frameTickRange, values []uint64) []byte {
	width, layout, base := offsetLayout(span)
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
