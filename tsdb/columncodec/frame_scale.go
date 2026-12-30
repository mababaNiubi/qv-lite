package columncodec

import "math"

// Without a precision hint, sample a few rows to propose a decimal grid.
// Both writers subsequently require every original IEEE word to match.
func frameScale(words []uint64) (places byte, widened, ok bool) {
	sample := [...]uint64{words[0], words[len(words)/3], words[2*len(words)/3], words[len(words)-1]}
	mayWiden := true
	for _, word := range sample {
		mayWiden = mayWiden && word == widenedFloat32(math.Float64frombits(word))
	}
	for places := byte(0); places <= 7; places++ {
		scale := math.Pow10(int(places))
		exact, asFloat32 := true, mayWiden
		for _, word := range sample {
			_, ref, ok := tickReference(word, scale)
			exact = exact && ok && word == ref
			asFloat32 = asFloat32 && ok && word == widenedFloat32(math.Float64frombits(ref))
			if !exact && !asFloat32 {
				break
			}
		}
		if exact || asFloat32 {
			return places, !exact, true
		}
	}
	return 0, false, false
}

func exactFrameTick(word uint64, scale float64) (uint64, bool) {
	product := math.Float64frombits(word) * scale
	// 开区间同时排除 NaN 与 ±Inf，保证整数转换落在 (-2^62, 2^62) 内。
	if !(product > -0x1p62 && product < 0x1p62) {
		return 0, false
	}
	var q int64
	if product >= 0x1p52 || product <= -0x1p52 {
		q = int64(product)
	} else if product >= 0 {
		q = int64(product + 0.5)
	} else {
		q = int64(product - 0.5)
	}
	return uint64(q), math.Float64bits(float64(q)/scale) == word
}

func matchesTickStride(words []uint64, first, step uint64, scale float64) bool {
	last := len(words) - 1
	if math.Float64bits(float64(int64(first+uint64(last)*step))/scale) != words[last] {
		return false
	}
	q := first + step
	for i := 2; i < last; i++ {
		q += step
		if math.Float64bits(float64(int64(q))/scale) != words[i] {
			return false
		}
	}
	return true
}

type frameTickRange struct {
	low, high, minStep, maxStep int64
}

// The first two ticks are already verified. tickReference bounds each tick
// to (-2^62, 2^62), so both the span and each adjacent signed step fit.
func fillFrameTicks(values, words []uint64, scale float64, prefix []byte) (frameTickRange, bool) {
	a, b := int64(values[0]), int64(values[1])
	span := frameTickRange{min(a, b), max(a, b), b - a, b - a}
	for i := 2; i <= len(prefix); i++ {
		q := values[i-1] + unzigzag(uint64(prefix[i-1]))
		values[i] = q
		span.low, span.high = min(span.low, int64(q)), max(span.high, int64(q))
		// The next step exceeds the byte range, so exact prefix step extrema
		// cannot change the layout.
	}
	for i := max(2, len(prefix)+1); i < len(words); i++ {
		q := values[i-1]
		if words[i] != words[i-1] {
			var ok bool
			q, ok = exactFrameTick(words[i], scale)
			if !ok {
				return span, false
			}
		}
		step := int64(q - values[i-1])
		span.minStep, span.maxStep = min(span.minStep, step), max(span.maxStep, step)
		span.low, span.high = min(span.low, int64(q)), max(span.high, int64(q))
		values[i] = q
	}
	return span, true
}
