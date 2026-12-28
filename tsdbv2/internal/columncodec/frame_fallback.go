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

// Use the same search range as frameScale and the sampling budget of
// frameFallbackStrategy. Reject noise if both initial probes miss.
// Ties prefer the coarser grid. Sampling never authorizes rounding.
func repairPlaces(words []uint64) (uint8, bool) {
	const samples = 16
	if len(words) < 4*samples {
		return 0, false
	}
	var hits [8]int
	best := 0
	for i := range samples {
		word := words[i*(len(words)-1)/(samples-1)]
		for p := range hits {
			if hits[p]+samples-i < samples/2 {
				continue
			}
			_, ref, ok := tickReference(word, math.Pow10(p))
			if ok && zigzag(word-ref) < 1<<7 {
				hits[p]++
				if hits[p] > hits[best] || hits[p] == hits[best] && p < best {
					best = p
				}
			}
		}
		if (i == 1 && hits[best] == 0) || hits[best]+samples-i-1 < samples/2 {
			return 0, false
		}
	}
	return uint8(best), true
}
