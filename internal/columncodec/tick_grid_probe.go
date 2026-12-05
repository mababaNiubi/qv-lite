//go:build qv_tick_grid_probe

package columncodec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

// This file is used with run-tick-grid-probe.ps1. The overlay keeps the
// existing integer and repair writers and changes only the reference scale.
// The switches are local to the single-threaded benchmark process.

var enableTickGrid, reduceTickGrid bool
var declaredMeanCount byte
var dictionaryMeanRateProbe bool

func SetDictionaryMeanRateProbe(enabled bool) { dictionaryMeanRateProbe = enabled }

func SetTickGridProbe(enabled bool)     { enableTickGrid = enabled }
func SetTickGridReduction(enabled bool) { reduceTickGrid = enabled }

// The optional count comes from the aggregation operation, outside the
// floating-point measurements. Zero selects the ordinary inference experiment.
func SetTickGridMeanCount(count byte) { declaredMeanCount = count }

func chooseTickDivisor(words []uint64, scale float64) byte {
	const samples = 16
	if len(words) < 4*samples {
		return 1
	}
	var votes [maxTickDivisor + 1]int
	for i := range samples {
		word := words[(2*i+1)*len(words)/(2*samples)]
		_, ref, ok := tickReference(word, scale)
		if !ok {
			return 1
		}
		if zigzag(word-ref) < 128 {
			continue // The ordinary decimal already has a zero or one-byte repair.
		}
		product := math.Float64frombits(word) * scale
		d := closestTickDivisor(math.Abs(product - math.Round(product)))
		if d == 1 {
			continue
		}
		_, ref, ok = tickReference(word, scale*float64(d))
		if ok && zigzag(word-ref) < 128 {
			votes[d]++
		}
	}
	best := byte(1)
	for d := byte(2); d <= maxTickDivisor; d++ {
		if votes[d] > votes[best] {
			best = d
		}
	}
	if votes[best] < 2 {
		return 1
	}
	// Check eight adjacent pairs distinct from the proposal sample. This
	// charges for wider tick deltas as well as for the extra byte per tile.
	// It estimates representation cost; only a real frame gives the Zstd size.
	if cheaperTickScale(words, scale, scale*float64(best), 1) {
		return best
	}
	return 1
}

// An upstream count removes the search for a denominator. Verify the hint
// against observed values because outages or changed aggregation intervals
// can make a nominal count wrong. An accepted hint uses the same format.
func confirmedMeanCount(words []uint64, scale float64, count byte) byte {
	if count < 2 || count > maxTickDivisor || len(words) < 64 {
		return 1
	}
	fine := scale * float64(count)
	hits := 0
	for i := range 16 {
		word := words[(2*i+1)*len(words)/32]
		_, oldRef, ok := tickReference(word, scale)
		if !ok {
			return 1
		}
		if zigzag(word-oldRef) < 128 {
			continue
		}
		_, ref, ok := tickReference(word, fine)
		if ok && zigzag(word-ref) < 128 {
			hits++
			if hits == 2 {
				if cheaperTickScale(words, scale, fine, 1) {
					return count
				}
				return 1
			}
		}
	}
	return 1
}

func cheaperTickScale(words []uint64, oldScale, newScale float64, headerBytes int) bool {
	const samples = 16
	extraBits := 0
	for i := range samples / 2 {
		start := i * len(words) / (samples / 2)
		oldBits, okOld := tickPairBits(words[start:start+2], oldScale)
		newBits, okNew := tickPairBits(words[start:start+2], newScale)
		if !okOld || !okNew {
			return false
		}
		extraBits += newBits - oldBits
	}
	return extraBits*len(words)+8*samples*headerBytes < 0
}

func tickPairBits(words []uint64, scale float64) (int, bool) {
	var ticks [2]uint64
	cost := 0
	for i, word := range words {
		q, ref, ok := tickReference(word, scale)
		if !ok {
			return 0, false
		}
		ticks[i] = q
		if diff := word - ref; diff != 0 {
			cost += 8 * varintSize(zigzag(diff))
		}
	}
	// One observed adjacent delta estimates the per-row width of both rows.
	return cost + 2*bits.Len64(zigzag(ticks[1]-ticks[0])), true
}

// A finer grid can leave nearly every integer divisible by the same number.
// Estimate a common factor in four independent sets spread across the tile.
// One off-grid observation may spoil one GCD; it cannot spoil the other sets.
func chooseTickReduction(words []uint64, fine float64) uint64 {
	if fine > 1<<52 || len(words) < 64 {
		return 1
	}
	var common [4]uint64
	for i := range common {
		g := uint64(fine)
		for j := range 4 {
			word := words[(2*(4*j+i)+1)*len(words)/32]
			tick, _, ok := tickReference(word, fine)
			if !ok {
				return 1
			}
			if int64(tick) < 0 {
				tick = -tick
			}
			for tick != 0 {
				g, tick = tick, g%tick
			}
		}
		common[i] = g
	}
	best, most := uint64(1), 1
	for _, g := range common {
		if g < 2 {
			continue
		}
		votes := 0
		for _, other := range common {
			if other%g == 0 {
				votes++
			}
		}
		if votes > most || votes == most && votes >= 2 && g > best {
			best, most = g, votes
		}
	}
	if best > 1 && cheaperTickScale(words, fine, fine/float64(best), varintSize(best)) {
		return best
	}
	return 1
}

func (e *Encoder) appendProbeTickRepairs(dst []byte, words []uint64, places uint8) ([]byte, bool) {
	if enableTickGrid {
		scale := math.Pow10(int(places))
		var d byte
		if declaredMeanCount == 0 {
			d = chooseTickDivisor(words, scale)
		} else {
			d = confirmedMeanCount(words, scale, declaredMeanCount)
		}
		if d > 1 {
			g := uint64(1)
			if reduceTickGrid {
				g = chooseTickReduction(words, scale*float64(d))
			}
			var buf [13]byte
			header := appendTickGridHeader(buf[:0], places, d, g)
			if data, ok := e.appendRepairBody(dst, words, scale*float64(d)/float64(g), header); ok {
				return data, true
			}
		}
	}
	header := [2]byte{byte(tickRepairs), places}
	return e.appendRepairBody(dst, words, math.Pow10(int(places)), header[:])
}

func appendTickGridHeader(dst []byte, places, d byte, g uint64) []byte {
	if d == 1 {
		return append(dst, byte(tickRepairs), places)
	}
	if g > 1 {
		return binary.AppendUvarint(append(dst, byte(tickRepairs), places|0xc0, d), g)
	}
	return append(dst, byte(tickRepairs), places|0x80, d)
}

func readTickGridHeader(r *reader, places byte) (byte, byte, uint64) {
	if places&0x80 == 0 {
		return places, 1, 1
	}
	d := r.byte()
	if d < 2 || d > maxTickDivisor {
		r.bad = true
	}
	p := places & 0x3f
	g := uint64(1)
	if places&0x40 != 0 {
		g = r.uvarint()
		scale := math.Pow10(int(p)) * float64(d)
		// Arithmetic and the serialized divisor must be exact. The unreduced
		// form is available for larger decimal scales.
		if p > 19 || scale > 1<<52 || g < 2 || g > uint64(scale) || uint64(scale)%g != 0 {
			r.bad = true
		}
	}
	return p, d, g
}

// TickGridUsage is collected during a separate decode, outside timed loops.
// Varint bytes count only the nonzero displacement magnitudes before any
// dictionary, position coding or Zstd. They are not a predicted file size.
type TickGridUsage struct {
	Multipliers                                            map[uint64]int
	Divisors                                               [maxTickDivisor + 1]int
	Rows, OldWide, NewWide, OldVarintBytes, NewVarintBytes int
	ReducedGroups, AllRows                                 int
	IntegerStream, RepairStream                            []byte
	Layouts                                                [3]int
}

var tickGridReadStats *TickGridUsage

func (s *TickGridUsage) collect(r *reader, dst []uint64, places, d byte, g uint64, integerStart, repairStart []byte) {
	if r.bad {
		return
	}
	s.AllRows += len(dst)
	s.IntegerStream = append(s.IntegerStream, integerStart[:len(integerStart)-len(repairStart)]...)
	s.RepairStream = append(s.RepairStream, repairStart[:len(repairStart)-len(r.data)]...)
	s.Layouts[repairStart[0]]++
	if d == 1 {
		return
	}
	if g > 1 {
		s.ReducedGroups++
	}
	scale := math.Pow10(int(places))
	s.Divisors[d]++
	s.Rows += len(dst)
	for _, word := range dst {
		for i, m := range [2]float64{scale, scale * float64(d) / float64(g)} {
			_, ref, _ := tickReference(word, m)
			if diff := zigzag(word - ref); diff != 0 {
				n := varintSize(diff)
				if i == 0 {
					s.OldVarintBytes += n
					if n > 1 {
						s.OldWide++
					}
				} else {
					s.NewVarintBytes += n
					if n > 1 {
						s.NewWide++
					}
				}
			}
		}
	}
}

// Alternative tested against the inexpensive estimate on the same input.
func meanDictionaryCost(words []uint64, scale uint64) (int, bool) {
	const sample = 32
	var symbols [sample]uint64
	var freq [sample]int
	unique, nonzero, repairBytes, deltaBits := 0, 0, 0, 0
	for i := range 8 {
		start := i * len(words) / 8
		var previous uint64
		for j, word := range words[start : start+4] {
			q, ref, ok := tickReference(word, float64(scale))
			if !ok {
				return 0, false
			}
			if j != 0 {
				deltaBits += bits.Len64(zigzag(q - previous))
			}
			previous = q
			code := zigzag(word - ref)
			if code != 0 {
				nonzero++
				repairBytes += varintSize(code)
			}
			id := slices.Index(symbols[:unique], code)
			if id < 0 {
				id = unique
				symbols[id] = code
				unique++
			}
			freq[id]++
		}
	}
	n := len(words)
	integerCost := deltaBits * n / (sample - 8)
	direct := 8*repairBytes*n/sample + min(n, 8*nonzero*n/sample+8)
	if nonzero == 0 {
		return integerCost, true
	}

	// 旧格式能把反复出现的长修正只写一次。表中每个已见值按变长整数
	// 计价，单次出现的值用来估计剩余行可能需要多少新表项。
	entries, tableBytes, singles, singletonBytes, idBits := 0, 0, 0, 0, 0
	for j, code := range symbols[:unique] {
		count := freq[j]
		idBits += count * bits.Len(uint((sample-1)/count))
		if code == 0 {
			continue
		}
		entries++
		width := varintSize(code)
		tableBytes += width
		if count == 1 {
			singles++
			singletonBytes += width
		}
	}
	if entries+singles*(n-sample)/sample <= 255 {
		table := 8 * (1 + tableBytes + singletonBytes*(n-sample)/sample)
		direct = min(direct, table+idBits*n/sample)
	}
	return integerCost + direct, true
}

func (s *TickGridUsage) Inspect(encoded []byte) error {
	tickGridReadStats = s
	defer func() { tickGridReadStats = nil }()
	_, err := Decode(encoded)
	return err
}
