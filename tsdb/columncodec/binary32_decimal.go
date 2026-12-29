package columncodec

import (
	"math"
	"slices"
)

// A source can round a physical decimal reading to Float32 before it is
// widened to Float64. Recover the decimal integer only when that exact path
// reproduces every input bit. The caller supplies the field's decimal scale.
func (e *Encoder) appendBinary32Decimal(dst []byte, words []uint64, places uint8) ([]byte, bool) {
	if len(words) < 8 {
		return dst, false
	}
	scale := math.Pow10(int(places))
	for _, row := range [...]int{0, len(words) / 2, len(words) - 1} {
		if _, ok := binary32Tick(words[row], scale); !ok {
			return dst, false
		}
	}
	e.values = slices.Grow(e.values[:0], len(words))[:len(words)]
	for i, word := range words {
		tick, ok := binary32Tick(word, scale)
		if !ok {
			return dst, false
		}
		e.values[i] = tick
	}
	start := len(dst)
	dst = append(dst, byte(binary32Decimal), places)
	dst = e.appendWords(dst, Int64, e.values, Options{})
	// Exact Float32 rows need no correction bytes. Two headers are the
	// same size, so the integer layout must beat four bytes per input.
	if len(dst)-start >= 2+4*len(words) {
		return dst[:start], false
	}
	return dst, true
}

func binary32Tick(word uint64, scale float64) (uint64, bool) {
	tick, reference, ok := tickReference(word, scale)
	return tick, ok && word == widenedFloat32(math.Float64frombits(reference))
}

func binary32TickWord(tick uint64, scale float64) uint64 {
	return widenedFloat32(float64(int64(tick)) / scale)
}

// Widen after the Float32 rounding on both sides of the round trip.
func widenedFloat32(value float64) uint64 {
	return math.Float64bits(float64(float32(value)))
}

func readBinary32Decimal(r *reader, dst []uint64) {
	places := r.byte()
	if r.bad || places > 19 {
		r.bad = true
		return
	}
	readWords(r, Int64, dst, true)
	if r.bad {
		return
	}
	scale := math.Pow10(int(places))
	for i, tick := range dst {
		dst[i] = binary32TickWord(tick, scale)
	}
}
