package columncodec

import "math"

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
