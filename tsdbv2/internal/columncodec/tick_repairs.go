package columncodec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

const (
	sparseTickRepairs = iota
	dictionaryTickRepairs
	bitmapTickRepairs
)

// Plain descriptors 0..19 are decimal places. For a mean, the decoder
// needs only the final integer multiplier, regardless of how it was found.
const explicitRepairScale byte = 0xff

// An exact bit displacement keeps repeated offsets together even if an XOR
// against different references would flip different runs of high bits.
func (e *Encoder) appendTickRepairs(dst []byte, words []uint64, places uint8) ([]byte, bool) {
	if len(words) < 8 {
		return e.appendTicks(dst, words, places, 0, false)
	}
	header := [2]byte{byte(tickRepairs), places}
	return e.appendRepairBody(dst, words, math.Pow10(int(places)), header[:])
}

func (e *Encoder) appendMeanRepairs(dst []byte, words []uint64, multiplier uint64) ([]byte, bool) {
	var buf [2 + binary.MaxVarintLen64]byte
	buf[0], buf[1] = byte(tickRepairs), explicitRepairScale
	header := binary.AppendUvarint(buf[:2], multiplier)
	return e.appendRepairBody(dst, words, float64(multiplier), header)
}

func (e *Encoder) appendRepairBody(dst []byte, words []uint64, scale float64, header []byte) ([]byte, bool) {
	if costlyTickRepairs(words, scale) {
		return dst, false
	}
	e.values = slices.Grow(e.values[:0], len(words))[:len(words)]
	e.patches = e.patches[:0]
	positionBytes, repairBytes, previous := 0, 0, -1
	for i, word := range words {
		tick, reference, ok := tickReference(word, scale)
		if !ok {
			return dst, false
		}
		e.values[i] = tick
		diff := word - reference
		if diff == 0 {
			continue
		}
		encoded := zigzag(diff)
		positionBytes += varintSize(uint64(i - previous))
		repairBytes += (bits.Len64(encoded) + 6) / 7
		previous = i
		e.patches = append(e.patches, patch{row: i, value: encoded})
	}
	if len(e.patches) == 0 && header[1] <= 19 {
		return e.appendTickPrediction(dst, e.values, header[1], 0, false), true
	}
	positionBytes += varintSize(uint64(len(e.patches)))
	bitmapBytes := (len(words) + 7) / 8
	directBytes := repairBytes + min(positionBytes, bitmapBytes)
	start := len(dst)
	dst = e.appendWords(append(dst, header...), Int64, e.values, Options{})
	// Each layout needs a one-byte selector. Limit the correction budget
	// before writing so rejected groups can keep their original fallback.
	budget := 8*len(words) - (len(dst) - start)
	if directBytes > len(words)+1 {
		if data, ok := e.appendRepairIDs(dst, len(words), min(budget, directBytes)); ok {
			return data, true
		}
	}
	if directBytes >= budget {
		return dst[:start], false
	}
	if bitmapBytes < positionBytes {
		dst = append(dst, bitmapTickRepairs)
		bitmapStart := len(dst)
		dst = append(dst, make([]byte, bitmapBytes)...)
		for _, p := range e.patches {
			dst[bitmapStart+p.row/8] |= 1 << (p.row % 8)
			dst = binary.AppendUvarint(dst, p.value)
		}
		return dst, true
	}
	return appendPatches(append(dst, sparseTickRepairs), e.patches), true
}

// Use a bounded sample to bypass the full scan when sampled values have
// different references and every sampled repair is both wide and distinct.
// Five bytes of displacement plus a position already uses six bytes before
// the reference values. Small or recurring corrections keep the route open.
func costlyTickRepairs(words []uint64, scale float64) bool {
	if len(words) < 128 {
		return false
	}
	var seen [16]uint64
	var firstTick uint64
	var varied bool
	for i := range seen {
		word := words[i*(len(words)-1)/(len(seen)-1)]
		tick, reference, ok := tickReference(word, scale)
		if !ok {
			return true
		}
		if i == 0 {
			firstTick = tick
		}
		varied = varied || tick != firstTick
		encoded := zigzag(word - reference)
		if encoded < 1<<28 || slices.Contains(seen[:i], encoded) {
			return false
		}
		seen[i] = encoded
	}
	return varied
}

func (e *Encoder) appendRepairIDs(dst []byte, rows, limit int) ([]byte, bool) {
	tableBytes := 1 + rows // count and one ID per row, including exact references
	if tableBytes >= limit {
		return dst, false
	}
	if e.repairIDs == nil {
		e.repairIDs = make(map[uint64]byte)
	}
	clear(e.repairIDs)
	var table [256]uint64
	var rowIDs [maxTileRows]byte
	for _, p := range e.patches {
		id, found := e.repairIDs[p.value]
		if !found {
			tableBytes += (bits.Len64(p.value) + 6) / 7
			if tableBytes >= limit || len(e.repairIDs) == len(table)-1 {
				return dst, false
			}
			id = byte(len(e.repairIDs) + 1)
			e.repairIDs[p.value], table[id] = id, p.value
		}
		rowIDs[p.row] = id
	}
	dst = append(dst, dictionaryTickRepairs, byte(len(e.repairIDs)))
	for _, encoded := range table[1 : len(e.repairIDs)+1] {
		dst = binary.AppendUvarint(dst, encoded)
	}
	return append(dst, rowIDs[:rows]...), true
}

func readRepairScale(r *reader, descriptor byte) float64 {
	if descriptor <= 19 {
		return math.Pow10(int(descriptor))
	}
	if descriptor == explicitRepairScale {
		m := r.uvarint()
		if m > 0 && m <= maxMeanMultiplier {
			return float64(m)
		}
	}
	r.bad = true
	return 0
}

func readTickRepairs(r *reader, dst []uint64) {
	readRepairWindow(r, dst, 0, len(dst))
}

func readRepairWindow(r *reader, dst []uint64, lo, hi int) {
	descriptor := r.byte()
	scale := readRepairScale(r, descriptor)
	if r.bad || len(dst) < 8 {
		r.bad = true
		return
	}
	readWords(r, Int64, dst, true)
	if r.bad {
		return
	}
	layout := r.byte()
	if r.bad {
		return
	}
	if layout == dictionaryTickRepairs {
		readRepairIDs(r, dst, scale, lo, hi)
		return
	}
	for i := lo; i < hi; i++ {
		dst[i] = math.Float64bits(float64(int64(dst[i])) / scale)
	}
	switch layout {
	case sparseTickRepairs:
		readPatches(r, len(dst), func(i int, value uint64) bool {
			dst[i] += unzigzag(value)
			return value != 0
		})
	case bitmapTickRepairs:
		readRepairBitmap(r, dst)
	default:
		r.bad = true
	}
}

func readRepairBitmap(r *reader, dst []uint64) {
	bitmap := r.take((len(dst) + 7) / 8)
	if r.bad || !validBitmap(bitmap, len(dst)) {
		r.bad = true
		return
	}
	for i, mask := range bitmap {
		for mask != 0 {
			value := r.uvarint()
			if r.bad || value == 0 {
				r.bad = true
				return
			}
			dst[i*8+bits.TrailingZeros8(mask)] += unzigzag(value)
			mask &= mask - 1
		}
	}
}

func readRepairIDs(r *reader, dst []uint64, scale float64, lo, hi int) {
	count := int(r.byte())
	if r.bad || count == 0 || count > len(dst) {
		r.bad = true
		return
	}
	var table [256]uint64
	for i := 1; i <= count; i++ {
		entry := r.uvarint()
		if r.bad || entry == 0 {
			r.bad = true
			return
		}
		table[i] = unzigzag(entry)
	}
	ids := r.take(len(dst))
	if r.bad {
		return
	}
	for _, id := range ids[:lo] {
		if int(id) > count {
			r.bad = true
			return
		}
	}
	for _, id := range ids[hi:] {
		if int(id) > count {
			r.bad = true
			return
		}
	}
	for i := lo; i < hi; i++ {
		tick := dst[i]
		if id := int(ids[i]); id > count {
			r.bad = true
			return
		}
		dst[i] = math.Float64bits(float64(int64(tick))/scale) + table[ids[i]]
	}
}
