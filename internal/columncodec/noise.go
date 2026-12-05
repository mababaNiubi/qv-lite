package columncodec

import (
	"math"
	"slices"
)

func (e *Encoder) appendImpulses(dst []byte, words []uint64) []byte {
	if len(words) < 16 {
		return appendRaw(dst, words, false)
	}
	typical := typicalStep(words)
	e.values = slices.Grow(e.values[:0], len(words))[:len(words)]
	e.patches = e.patches[:0]
	for i, word := range words {
		e.values[i] = ordered(word)
	}
	for i := 1; i+1 < len(words); i++ {
		left := math.Float64frombits(words[i-1])
		center := math.Float64frombits(words[i])
		right := math.Float64frombits(words[i+1])
		if !finite(left) || !finite(center) || !finite(right) {
			continue
		}
		span := math.Abs(right - left)
		a, b := center-left, center-right
		distance := min(math.Abs(a), math.Abs(b))
		if (a < 0) != (b < 0) || span > 2*typical || !finite(distance) ||
			!(distance > 8*max(typical, span)) {
			continue
		}
		// The neighbors agree while the center sits far on the same side
		// of both. Build a quiet predictor input and save exactly one repair.
		body := math.Float64bits(left/2 + right/2)
		if change := words[i] ^ body; change != 0 {
			e.values[i] = ordered(body)
			e.patches = append(e.patches, patch{row: i, value: change})
			if len(e.patches)*16 > len(words) {
				return e.appendFloats(dst, words, Options{})
			}
			i++ // The next row was evidence for the removed spike.
		}
	}
	data := e.appendPrediction(append(dst, byte(impulse)), e.values, secondDifference, 0, 0, allowPlanes|preserveLowByte)
	return keepOrRaw(dst, appendPatches(data, e.patches), words)
}

func typicalStep(words []uint64) float64 {
	var samples [30]float64
	n := 0
	width := min(10, (len(words)-1)/3)
	for window := range 3 {
		start := 1 + window*(len(words)-1-width)/2
		for i := start; i < start+width; i++ {
			step := math.Abs(math.Float64frombits(words[i]) - math.Float64frombits(words[i-1]))
			if finite(step) {
				samples[n] = step
				n++
			}
		}
	}
	if n == 0 {
		return math.Inf(1)
	}
	slices.Sort(samples[:n])
	return samples[n*3/4]
}
