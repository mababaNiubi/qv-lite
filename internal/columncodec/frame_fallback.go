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
