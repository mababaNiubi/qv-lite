package columncodec

import "math"

// The frame writer already tried exact decimal ticks, including promoted
// Float32 ticks. Probe at most 16 positions before choosing one existing
// representation. Both candidate writers check every row before accepting.
func (e *Encoder) appendFrameFallback(dst []byte, words []uint64, o Options) ([]byte, bool) {
	places := o.Places
	if !o.Decimal {
		// A trial scale for repairs only. This never quantizes an input.
		places = 3
	}
	switch frameFallbackStrategy(words, places) {
	case Binary32Rows:
		return appendBinary32Rows(dst, words, binary32Rows)
	case TickRepairs:
		return e.appendTickRepairs(dst, words, places)
	default:
		return dst, false
	}
}

func frameFallbackStrategy(words []uint64, places uint8) Strategy {
	const samples = 16
	if len(words) < 64 {
		return Auto
	}

	var sample [samples]uint64
	last := len(words) - 1
	binary := true
	for i := range sample {
		word := words[i*last/(samples-1)]
		sample[i] = word
		if binary {
			_, _, binary = binary32Adjustment(word)
		}
	}
	if binary {
		return Binary32Rows
	}

	scale := math.Pow10(int(places))
	cheap := 0
	for _, word := range sample {
		_, reference, ok := tickReference(word, scale)
		if !ok {
			return Auto
		}
		// A one-byte varint can represent a zero or small signed ULP repair.
		if zigzag(word-reference) < 1<<7 {
			cheap++
		}
	}
	if cheap >= samples/2 {
		return TickRepairs
	}
	return Auto
}


// appendFrameTicksRepairFallback is the lossless repair path used by the
// FrameTicksRepair strategy. On tiles where exact frame ticks failed, a small
// decimal-scale sample gates an exact TickRepairs attempt. Binary32Rows stays
// out of this default path because it can inflate slow float64 ULP ramps.
// Short tiles keep the existing Auto fallback and explicit precision hints
// keep the existing AdaptiveFrameTicks behavior.
func (e *Encoder) appendFrameTicksRepairFallback(dst []byte, words []uint64, o Options) ([]byte, bool) {
	if o.Decimal {
		return e.appendFrameFallback(dst, words, o)
	}
	if len(words) < 64 {
		return dst, false
	}
	places, ok := quickRepairPlaces(words)
	if !ok {
		return dst, false
	}
	return e.appendTickRepairs(dst, words, places)
}

var repairScales = [8]float64{1, 10, 100, 1000, 10000, 100000, 1000000, 10000000}

// quickRepairPlaces rejects random/noisy tiles with two sampled positions and
// otherwise picks the scale with the most cheap exact ULP repairs over 16
// positions. It only chooses a scale; appendTickRepairs validates every row.
func quickRepairPlaces(words []uint64) (uint8, bool) {
	if len(words) < 64 {
		return 0, false
	}
	last := len(words) - 1
	var cheap [8]int
	any := false
	for _, idx := range [2]int{(last / 4), (3 * last / 4)} {
		word := words[idx]
		for p := 0; p < 8; p++ {
			_, reference, ok := tickReference(word, repairScales[p])
			if ok && zigzag(word-reference) < 1<<7 {
				cheap[p]++
				any = true
			}
		}
	}
	if !any {
		return 0, false
	}
	const samples = 16
	cheap = [8]int{}
	for i := range samples {
		word := words[i*last/(samples-1)]
		for p := 0; p < 8; p++ {
			_, reference, ok := tickReference(word, repairScales[p])
			if ok && zigzag(word-reference) < 1<<7 {
				cheap[p]++
			}
		}
	}
	best := 0
	for p := 1; p < 8; p++ {
		if cheap[p] > cheap[best] {
			best = p
		}
	}
	if cheap[best] < samples/2 {
		return 0, false
	}
	return uint8(best), true
}
