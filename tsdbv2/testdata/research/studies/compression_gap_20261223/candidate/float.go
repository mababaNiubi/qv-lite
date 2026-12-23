package columncodec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

// Same retained-mantissa table as the current XDMI codec. A shared cut
// stabilizes the byte width. The per-value repair check preserves exact bits.
var xdmiPrecision = [...]int{
	0, 4, 7, 10, 14, 17, 20, 24, 27, 30, 34, 37, 40, 44, 47, 50, 54, 57, 60, 64,
}

func (e *Encoder) appendFloats(dst []byte, v []uint64, o Options) []byte {
	if o.Strategy.usesFrameTicks() {
		if data, ok := e.appendFramedFloats(dst, v, o); ok {
			return data
		}
		if o.Strategy == AdaptiveFrameTicks {
			if data, ok := e.appendFrameFallback(dst, v, o); ok {
				return keepOrRaw(dst, data, v)
			}
		}
		if o.Strategy == FrameTicksRepair {
			// Never take a repair path merely because it succeeded: encode the
			// ordinary Auto fallback into a separate buffer as well and keep the
			// strictly shorter representation. This bounds FrameTicksRepair by
			// the old FrameTicks/AdaptiveFrameTicks output for every input.
			repair, repaired := e.appendFrameTicksRepairFallback(nil, v, o)
			autoOpt := o
			autoOpt.Strategy = Auto
			base := e.appendFloats(nil, v, autoOpt)
			if repaired && len(repair) < len(base) {
				return append(dst, repair...)
			}
			return append(dst, base...)
		}
		o.Strategy = Auto
	}
	if o.Strategy == FloatDictionary {
		if data, ok := e.appendFloatDictionary(dst, v); ok {
			return data
		}
		o.Strategy = Binary32Rows
	}
	rowFallback := o.Strategy.usesFloatXORFallback()
	if o.Strategy == Periodic && len(v)/o.Period >= 2 {
		if o.Decimal {
			if data, ok := e.appendTicks(dst, v, o.Places, o.Period, true); ok {
				return keepOrRaw(dst, data, v)
			}
		}
		data := e.appendPrediction(append(dst, byte(periodXOR)), v, samePhaseXOR, 0, o.Period, allowPlanes)
		return keepOrRaw(dst, data, v)
	}
	if o.Strategy == SparseSpikes {
		return e.appendImpulses(dst, v)
	}
	if o.Strategy == Binary32Decimal && o.Decimal {
		if data, ok := e.appendBinary32Decimal(dst, v, o.Places); ok {
			return data
		}
	}
	if o.Decimal {
		if o.Strategy == Auto || rowFallback {
			if data, ok := e.appendTickChanges(dst, v, o.Places, false); ok {
				return data
			}
		}
		if o.Strategy == TickRepairs {
			if o.MeanSamples != 0 {
				if m := meanMultiplier(v, o.Places, o.MeanSamples); m != 0 {
					if data, ok := e.appendMeanRepairs(dst, v, m); ok {
						return keepOrRaw(dst, data, v)
					}
				}
			}
			if data, ok := e.appendTickRepairs(dst, v, o.Places); ok {
				return keepOrRaw(dst, data, v)
			}
		} else if o.Strategy != SplitTail {
			if data, ok := e.appendTicks(dst, v, o.Places, 0, o.Strategy == IntegerTicks); ok {
				return keepOrRaw(dst, data, v)
			}
		}
		if o.Places > 0 {
			if data, ok := e.appendFloatTail(dst, v, o.Places); ok {
				return keepOrRaw(dst, data, v)
			}
		}
	}
	var binaryFormat mode
	switch o.Strategy {
	case Binary32Fallback:
		binaryFormat = floatBinary32
	case Binary32Rows, Binary32Decimal:
		binaryFormat = binary32Rows
	case Binary32RawSplit:
		binaryFormat = binary32RawSplit
	case Binary32NarrowRows:
		binaryFormat = binary32NarrowRows
	case Binary32PrefixRows:
		binaryFormat = binary32PrefixRows
	}
	if binaryFormat != 0 {
		data, ok := e.appendBinary32(dst, v, binaryFormat)
		if ok {
			return keepOrRaw(dst, data, v)
		}
		dst = data
	}
	// An almost full-width XOR in multiple sampled neighbors is an inexpensive
	// reason to write raw. BytePlanes can still be selected during calibration.
	wide, sampled := 0, 0
	for _, start := range [...]int{1, max(1, len(v)/2-6)} {
		for i := start; i < min(start+12, len(v)); i++ {
			if bits.Len64(v[i]^v[i-1]) >= 54 {
				wide++
			}
			sampled++
		}
	}
	if wide*2 >= sampled || len(v) < 4 {
		return appendRaw(dst, v, false)
	}
	layout := allowPlanes
	if rowFallback {
		layout = 0
		if o.Strategy != XORRowFallback && o.Strategy != TickRepairs {
			layout = allowByteWidths
		}
	}
	data := append(dst, byte(floatTail), 0, 0)
	data = e.appendPrediction(data, v, previousXOR, 0, 0, layout)
	return keepOrRaw(dst, appendPatches(data, nil), v)
}

func tickReference(word uint64, scale float64) (uint64, uint64, bool) {
	product := math.Float64frombits(word) * scale
	// The open bound, including the comparison for NaN, keeps the float to
	// integer conversion within the exact signed range used by the encoder.
	if !(product > -0x1p62 && product < 0x1p62) {
		return 0, 0, false
	}
	q := int64(math.Round(product))
	return uint64(q), math.Float64bits(float64(q) / scale), true
}

func tickFor(word uint64, scale float64) (uint64, uint64, bool) {
	q, reference, ok := tickReference(word, scale)
	if !ok {
		return 0, 0, false
	}
	return q, word ^ reference, true
}

func (e *Encoder) appendTicks(dst []byte, v []uint64, places uint8, period int, correct bool) ([]byte, bool) {
	scale := math.Pow10(int(places))
	e.values = slices.Grow(e.values[:0], len(v))[:len(v)]
	e.patches = e.patches[:0]
	for i, word := range v {
		q, correction, ok := tickFor(word, scale)
		if !ok {
			return dst, false
		}
		e.values[i] = q
		if correction != 0 {
			if !correct || (len(e.patches)+1)*8 > len(v) {
				return dst, false
			}
			e.patches = append(e.patches, patch{row: i, value: correction})
		}
	}
	return e.appendTickPrediction(dst, e.values, places, period, correct), true
}

func (e *Encoder) appendTickPrediction(dst []byte, values []uint64, places uint8, period int, correct bool) []byte {
	var base uint64
	p := firstDifference
	if period != 0 {
		p = periodDifference
	} else if correct {
		base = minimum(values)
		p = samplePredictor(values, base)
	}
	layout := allowPlanes
	if period == 0 {
		layout |= allowSimple8b
	}
	data := e.appendPrediction(append(dst, byte(ticks), places), values, p, base, period, layout)
	return appendPatches(data, e.patches)
}

// AppendDecimalTicks writes a Float64 column of signed, already quantized
// ticks. Each word is uint64(int64Tick). Decoding divides those integers by
// 10^places. Callers that need signed zero or arbitrary float bits use Append.
func (e *Encoder) AppendDecimalTicks(dst []byte, words []uint64, places uint8) ([]byte, error) {
	if len(words) > MaxRows || places > 19 {
		return dst, ErrColumn
	}
	scale := math.Pow10(int(places))
	out := appendColumnHeader(dst, Float64, len(words), defaultTileRows, nil)
	for first := 0; first < len(words); first += defaultTileRows {
		tile := words[first:min(first+defaultTileRows, len(words))]
		same := true
		for _, q := range tile[1:] {
			if q != tile[0] {
				same = false
				break
			}
		}
		if same {
			out = binary.LittleEndian.AppendUint64(append(out, byte(constant)), math.Float64bits(float64(int64(tile[0]))/scale))
			continue
		}
		if data, ok := e.appendTickChanges(out, tile, places, true); ok {
			out = data
			continue
		}
		e.patches = e.patches[:0]
		data := e.appendTickPrediction(out, tile, places, 0, false)
		if len(data)-len(out) >= 1+8*len(tile) {
			out = append(data[:len(out)], byte(rawWords))
			for _, q := range tile {
				out = binary.LittleEndian.AppendUint64(out, math.Float64bits(float64(int64(q))/scale))
			}
			continue
		}
		out = data
	}
	return out, nil
}

func tailCut(v []uint64, places uint8) int {
	cut := 52
	found := false
	for _, word := range v {
		exponent := int(word>>52) & 0x7ff
		if exponent == 0 || exponent == 0x7ff {
			continue
		}
		retain := xdmiPrecision[places] + exponent - 1023
		if retain > 0 && retain < 52 {
			cut = min(cut, 52-retain)
			found = true
		}
	}
	if !found {
		return 0
	}
	return cut
}

func restoreXDMI(high uint64, scale float64) uint64 {
	value := math.Float64frombits(high)
	product := value * scale
	if value == 0 || !finite(product) {
		return high
	}
	// Cutting a mantissa truncates towards zero on either side of zero.
	if value < 0 {
		return math.Float64bits(math.Floor(product+1e-9) / scale)
	}
	return math.Float64bits(math.Ceil(product-1e-9) / scale)
}

func (e *Encoder) appendFloatTail(dst []byte, v []uint64, places uint8) ([]byte, bool) {
	cut := tailCut(v, places)
	if cut == 0 {
		return dst, false
	}
	scale, lowMask := math.Pow10(int(places)), (uint64(1)<<cut)-1
	e.values = slices.Grow(e.values[:0], len(v))[:len(v)]
	e.patches = e.patches[:0]
	for i, word := range v {
		high := word >> cut
		e.values[i] = high
		if restoreXDMI(high<<cut, scale) != word {
			if (len(e.patches)+1)*8 > len(v) {
				return dst, false
			}
			e.patches = append(e.patches, patch{row: i, value: word & lowMask})
		}
	}
	data := e.appendPrediction(append(dst, byte(floatTail), places, byte(cut)), e.values, previousXOR, 0, 0, allowPlanes)
	return appendPatches(data, e.patches), true
}

func readFloats(r *reader, dst []uint64, tag mode, complete bool) {
	switch tag {
	case ticks:
		places := r.byte()
		if places > 19 {
			r.bad = true
			return
		}
		allowed := uint8(arithmeticMask)
		if complete {
			allowed |= 1 << periodDifference
		}
		readPrediction(r, dst, allowed)
		if r.bad {
			return
		}
		scale := math.Pow10(int(places))
		for i, q := range dst {
			dst[i] = math.Float64bits(float64(int64(q)) / scale)
		}
		readXORPatches(r, dst)
	case floatTail:
		readFloatTail(r, dst)
	case periodXOR:
		if !complete {
			r.bad = true
			return
		}
		readPrediction(r, dst, 1<<samePhaseXOR)
	case impulse:
		readPrediction(r, dst, 1<<secondDifference)
		if r.bad {
			return
		}
		for i, word := range dst {
			dst[i] = unordered(word)
		}
		readXORPatches(r, dst)
	}
}

func readXORPatches(r *reader, dst []uint64) {
	readPatches(r, len(dst), func(i int, change uint64) bool {
		dst[i] ^= change
		return change != 0
	})
}

func readFloatTail(r *reader, dst []uint64) {
	places, cut := r.byte(), r.byte()
	if places > 19 || cut > 52 || (cut == 0) != (places == 0) {
		r.bad = true
		return
	}
	readPrediction(r, dst, 1<<previousXOR)
	if r.bad {
		return
	}
	if cut == 0 {
		if r.count(0) != 0 {
			r.bad = true
		}
		return
	}
	// Save which rows get exact original tails. Every row already contains
	// the recovered high word, independently of the exception stream.
	var patched [maxTileRows / 64]uint64
	for i, high := range dst {
		if high > (math.MaxUint64 >> cut) {
			r.bad = true
			return
		}
		dst[i] = high << cut
	}
	readPatches(r, len(dst), func(i int, low uint64) bool {
		if low >= uint64(1)<<cut {
			return false
		}
		patched[i/64] |= 1 << (i % 64)
		dst[i] |= low
		return true
	})
	scale := math.Pow10(int(places))
	for i, word := range dst {
		if patched[i/64]&(1<<(i%64)) == 0 {
			dst[i] = restoreXDMI(word, scale)
		}
	}
}
