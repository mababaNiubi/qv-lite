package columncodec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/jwilder/encoding/simple8b"
)

type predictor byte

const (
	firstDifference predictor = iota
	secondDifference
	blockOffset
	periodDifference
	previousXOR
	samePhaseXOR
)

func zigzag(value uint64) uint64 {
	return (value << 1) ^ uint64(int64(value)>>63)
}

func unzigzag(value uint64) uint64 {
	return (value >> 1) ^ -(value & 1)
}

func seedCount(p predictor, period, n int) int {
	switch p {
	case blockOffset:
		return 0
	case secondDifference:
		return min(2, n)
	case periodDifference, samePhaseXOR:
		return period
	default:
		return 1
	}
}

// Differences are computed modulo 2^64. Interpreting the result as signed
// for ZigZag preserves invertibility even at the signed integer boundaries.
func difference(p predictor, v []uint64, i int, base uint64, period int) uint64 {
	switch p {
	case blockOffset:
		return v[i] - base
	case secondDifference:
		return zigzag(v[i] - 2*v[i-1] + v[i-2])
	case periodDifference:
		return zigzag(v[i] - v[i-period])
	case previousXOR:
		return v[i] ^ v[i-1]
	case samePhaseXOR:
		return v[i] ^ v[i-period]
	default:
		return zigzag(v[i] - v[i-1])
	}
}

// samplePredictor compares arithmetic residuals without generating three
// complete encodings. Its cost is only a shortlist heuristic.
func samplePredictor(v []uint64, base uint64) predictor {
	best, score := firstDifference, math.MaxInt
	for _, candidate := range [...]predictor{firstDifference, blockOffset, secondDifference} {
		first := seedCount(candidate, 0, len(v))
		width := min(12, len(v)-first)
		if width == 0 {
			continue
		}
		cost := 8 * max(1, first)
		for window := range 3 {
			start := first + window*(len(v)-first-width)/2
			for i := start; i < start+width; i++ {
				r := difference(candidate, v, i, base, 0)
				cost += (bits.Len64(r) + 7) / 8
			}
		}
		if cost < score {
			best, score = candidate, cost
		}
	}
	return best
}

const (
	residualPlanes = byte(0x10)
	residualPacked = byte(0x20)
	residualRun    = byte(0x21)
	residualWidths = byte(0x22)
)

type residualOptions byte

const (
	allowSimple8b residualOptions = 1 << iota
	allowPlanes
	preserveLowByte
	allowByteWidths
)

func (e *Encoder) appendPrediction(dst []byte, values []uint64, p predictor, base uint64, period int, options residualOptions) []byte {
	dst = append(dst, byte(p))
	if p == periodDifference || p == samePhaseXOR {
		dst = binary.AppendUvarint(dst, uint64(period))
	}
	if p == blockOffset {
		dst = binary.LittleEndian.AppendUint64(dst, base)
	}
	first := seedCount(p, period, len(values))
	for _, word := range values[:first] {
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	n := len(values) - first
	e.residuals = slices.Grow(e.residuals[:0], n)[:n]
	for i := range e.residuals {
		e.residuals[i] = difference(p, values, i+first, base, period)
	}
	return e.appendResiduals(dst, e.residuals, options)
}

func readPrediction(r *reader, dst []uint64, allowed uint8) {
	p := predictor(r.byte())
	if p > samePhaseXOR || allowed&(1<<p) == 0 {
		r.bad = true
		return
	}
	period := 0
	if p == periodDifference || p == samePhaseXOR {
		period = r.count(len(dst) - 1)
		if period < 2 {
			r.bad = true
			return
		}
	}
	var base uint64
	if p == blockOffset {
		base = r.word()
	}
	first := seedCount(p, period, len(dst))
	for i := range first {
		dst[i] = r.word()
	}
	readResiduals(r, dst[first:])
	if r.bad {
		return
	}
	for i := first; i < len(dst); i++ {
		v := dst[i]
		switch p {
		case blockOffset:
			dst[i] = base + v
		case secondDifference:
			dst[i] = 2*dst[i-1] - dst[i-2] + unzigzag(v)
		case periodDifference:
			dst[i] = dst[i-period] + unzigzag(v)
		case previousXOR:
			dst[i] = dst[i-1] ^ v
		case samePhaseXOR:
			dst[i] = dst[i-period] ^ v
		default:
			dst[i] = dst[i-1] + unzigzag(v)
		}
	}
}

func (e *Encoder) appendResiduals(dst []byte, v []uint64, options residualOptions) []byte {
	if len(v) == 0 {
		return append(dst, 0, 0)
	}
	var combined, changed uint64
	var widths [9]int
	for _, value := range v {
		widths[(bits.Len64(value)+7)/8]++
		combined |= value
		changed |= value ^ v[0]
	}
	if changed == 0 && (len(v) > 2 || v[0] == 0) {
		return binary.AppendUvarint(append(dst, residualRun), v[0])
	}

	// Keep the regular low bytes in the main stream. Price only the
	// remaining high suffix and a two-byte position for each exception.
	width, best, covered := 8, len(v)*8+1, 0
	for w := range 8 {
		// Even with no exceptions this width needs w bytes per row and
		// one count byte. Wider candidates cannot beat that lower bound.
		if len(v)*w+1 >= best {
			break
		}
		covered += widths[w]
		if w == 0 && options&preserveLowByte != 0 {
			// Keep one symbol per row so Zstd sees the recurring narrow
			// difference pattern at its natural byte alignment.
			continue
		}
		cost := len(v)*w + varintSize(uint64(len(v)-covered))
		for k := w + 1; k < len(widths); k++ {
			cost += widths[k] * (2 + (8*(k-w)+6)/7)
		}
		if cost < best {
			width, best = w, cost
		}
	}
	if options&allowByteWidths != 0 {
		// One control byte per residual, then only its significant low
		// bytes. The histogram already gives the exact stage-one size.
		cost := len(v)
		for w, count := range widths {
			cost += w * count
		}
		if cost < min(best, len(v)*8) {
			return appendResidualWidths(append(dst, residualWidths), v, cost)
		}
	}
	if options&allowSimple8b != 0 && combined <= simple8b.MaxValue && len(v) >= 8 {
		e.packed = append(e.packed[:0], v...)
		packed, err := simple8b.EncodeAll(e.packed)
		if err == nil && 8*len(packed)+varintSize(uint64(len(packed))) < best {
			dst = binary.AppendUvarint(append(dst, residualPacked), uint64(len(packed)))
			for _, word := range packed {
				dst = binary.LittleEndian.AppendUint64(dst, word)
			}
			return dst
		}
	}
	planes := options&allowPlanes != 0 && width > 1
	tag := byte(width)
	if planes {
		tag |= residualPlanes
	}
	dst = appendWordsWidth(append(dst, tag), v, width, planes)
	if width == 8 {
		return dst
	}
	patchCount := 0
	for _, count := range widths[width+1:] {
		patchCount += count
	}
	dst = binary.AppendUvarint(dst, uint64(patchCount))
	if patchCount == 0 {
		return dst
	}
	for i, word := range v {
		if high := word >> (width * 8); high != 0 {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(i))
			dst = binary.AppendUvarint(dst, high)
		}
	}
	return dst
}

func readResiduals(r *reader, dst []uint64) {
	tag := r.byte()
	switch tag {
	case residualRun:
		value := r.uvarint()
		for i := range dst {
			dst[i] = value
		}
	case residualPacked:
		words := r.count(len(dst))
		var unpacked [240]uint64
		at := 0
		for range words {
			n, err := simple8b.Decode(&unpacked, r.word())
			if r.bad || err != nil || n > len(dst)-at {
				r.bad = true
				return
			}
			copy(dst[at:], unpacked[:n])
			at += n
		}
		r.bad = r.bad || at != len(dst)
	case residualWidths:
		readResidualWidths(r, dst)
	default:
		planes, width := tag&residualPlanes != 0, int(tag&^residualPlanes)
		if width > 8 || (planes && width < 2) {
			r.bad = true
			return
		}
		readWordsWidth(r, dst, width, planes)
		if width == 8 {
			return
		}
		last, count := -1, r.count(len(dst))
		for range count {
			indexBytes := r.take(2)
			high := r.uvarint()
			if r.bad {
				return
			}
			i := int(binary.LittleEndian.Uint16(indexBytes))
			if i <= last || i >= len(dst) || high == 0 || bits.Len64(high) > 64-width*8 {
				r.bad = true
				return
			}
			dst[i] |= high << (width * 8)
			last = i
		}
	}
}

func appendResidualWidths(dst []byte, words []uint64, size int) []byte {
	start := len(dst)
	dst = slices.Grow(dst, size+8)
	dst = append(dst, make([]byte, len(words))...)
	for i, word := range words {
		width := (bits.Len64(word) + 7) / 8
		dst[start+i] = byte(width)
		if width != 0 {
			end := len(dst)
			dst = binary.LittleEndian.AppendUint64(dst, word)[:end+width]
		}
	}
	return dst
}

func readResidualWidths(r *reader, dst []uint64) {
	widths := r.take(len(dst))
	if r.bad {
		return
	}
	for i, width := range widths {
		if width > 8 {
			r.bad = true
			return
		}
		data := r.take(int(width))
		if r.bad || (width != 0 && data[width-1] == 0) {
			r.bad = true
			return
		}
		var word [8]byte
		copy(word[:], data)
		dst[i] = binary.LittleEndian.Uint64(word[:])
	}
}

// Words of the same width may stay together or contribute each byte to
// its own plane. Truncation here is safe when high suffixes follow.
func appendWordsWidth(dst []byte, values []uint64, width int, planes bool) []byte {
	if width == 0 {
		return dst
	}
	start := len(dst)
	size := width * len(values)
	dst = slices.Grow(dst, size)[:start+size]
	body := dst[start:]
	switch {
	case width == 1:
		for i, word := range values {
			body[i] = byte(word)
		}
	case planes:
		for plane := range width {
			lane := body[plane*len(values) : (plane+1)*len(values)]
			shift := uint(8 * plane)
			for i, word := range values {
				lane[i] = byte(word >> shift)
			}
		}
	case width == 8:
		for _, word := range values {
			binary.LittleEndian.PutUint64(body, word)
			body = body[8:]
		}
	default:
		for _, word := range values {
			for i := range body[:width] {
				body[i] = byte(word)
				word >>= 8
			}
			body = body[width:]
		}
	}
	return dst
}

func readWordsWidth(r *reader, dst []uint64, width int, planes bool) {
	data := r.take(width * len(dst))
	if r.bad {
		return
	}
	switch {
	case width == 0:
		// A row with a high-byte exception also starts at zero.
		clear(dst)
	case width == 1:
		for i, b := range data {
			dst[i] = uint64(b)
		}
	case planes:
		clear(dst)
		for plane := range width {
			for i, value := range data[plane*len(dst) : (plane+1)*len(dst)] {
				dst[i] |= uint64(value) << (8 * plane)
			}
		}
	case width == 8:
		for i := range dst {
			dst[i] = binary.LittleEndian.Uint64(data[i*8:])
		}
	default:
		for i := range dst {
			var value uint64
			for offset := range width {
				value |= uint64(data[i*width+offset]) << (8 * offset)
			}
			dst[i] = value
		}
	}
}
