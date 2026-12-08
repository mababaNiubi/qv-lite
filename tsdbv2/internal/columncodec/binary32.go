package columncodec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

// Store the binary32 bit pattern and the exact displacement, in binary64 bit
// space, from its promoted value. The displacement is never fed back into
// the predictor for the binary32 stream.
func (e *Encoder) appendBinary32(dst []byte, words []uint64, format mode) ([]byte, bool) {
	if len(words) < 8 {
		return dst, false
	}
	// A failure at any sampled row already rules out this whole tile.
	// Reject it before reserving scratch, then check all rows if it passes.
	for _, row := range [...]int{0, len(words) / 2, len(words) - 1} {
		if _, _, ok := binary32Adjustment(words[row]); !ok {
			return dst, false
		}
	}
	if format == binary32Rows || format == binary32NarrowRows || format == binary32PrefixRows {
		return appendBinary32Rows(dst, words, format)
	}
	e.values = slices.Grow(e.values[:0], len(words))[:len(words)]
	e.adjustments = slices.Grow(e.adjustments[:0], len(words))[:len(words)]
	var used byte
	for i, word := range words {
		base, adjustment, ok := binary32Adjustment(word)
		if !ok {
			return dst, false
		}
		e.values[i], e.adjustments[i] = uint64(base), adjustment
		used |= adjustment
	}
	if format == binary32RawSplit {
		return e.appendBinary32RawSplit(dst, used != 0), true
	}
	width := bits.Len8(used)
	dst = append(dst, byte(floatBinary32), byte(width))
	dst = e.appendPrediction(dst, e.values, previousXOR, 0, 0, 0)
	if width == 0 {
		return dst, true
	}
	dst = slices.Grow(dst, (width*len(words)+7)/8)
	var register uint16
	var pending int
	for _, adjustment := range e.adjustments {
		register |= uint16(adjustment) << pending
		pending += width
		if pending >= 8 {
			dst = append(dst, byte(register))
			register >>= 8
			pending -= 8
		}
	}
	if pending != 0 {
		dst = append(dst, byte(register))
	}
	return dst, true
}

// Write into the final row layout while validating, without a temporary
// reference or correction array. Roll back the append if any row fails.
func appendBinary32Rows(dst []byte, words []uint64, format mode) ([]byte, bool) {
	const rawHeader = 2
	const narrowHeader = 7
	narrow := format != binary32Rows
	start := len(dst)
	header := rawHeader
	if narrow {
		header = narrowHeader
	}
	dst = slices.Grow(dst, header+5*len(words))
	dst = append(dst, make([]byte, header)...)
	var used byte
	low, high := uint32(math.MaxUint32), uint32(0)
	for _, word := range words {
		base, adjustment, ok := binary32Adjustment(word)
		if !ok {
			return dst[:start], false
		}
		dst = binary.LittleEndian.AppendUint32(dst, base)
		dst = append(dst, adjustment)
		used |= adjustment
		if narrow {
			low, high = min(low, base), max(high, base)
		}
	}
	if narrow {
		body := dst[start+narrowHeader:]
		if format == binary32PrefixRows {
			width := (bits.Len32(low^high) + 7) / 8
			rowWidth := width + binary32RowWidth(used) - 4
			if width >= 1 && width < 4 && narrowHeader+rowWidth*len(words) < rawHeader+binary32RowWidth(used)*len(words) {
				for i := range words {
					row := body[5*i : 5*i+5]
					correction := row[4]
					copy(body[i*rowWidth:], row[:width])
					if used != 0 {
						body[i*rowWidth+width] = correction
					}
				}
				dst[start], dst[start+1], dst[start+2] = byte(format), byte(width), byte(rowWidth-width)
				binary.LittleEndian.PutUint32(dst[start+3:], low&^(uint32(1)<<(8*width)-1))
				return dst[:start+narrowHeader+rowWidth*len(words)], true
			}
		} else if width, correctionBits := binary32TokenWidth(low, high, used); width >= 1 && width <= 4 &&
			narrowHeader+width*len(words) < rawHeader+binary32RowWidth(used)*len(words) {
			// Every record still fits in a whole number of bytes and is
			// independent of the preceding record. Shrink in place.
			for i := range words {
				source := body[5*i : 5*i+5]
				offset := binary.LittleEndian.Uint32(source[:4]) - low
				token := offset<<correctionBits | uint32(source[4])
				// Writing four bytes after reading the row cannot touch
				// the next source row, even when the token uses fewer.
				binary.LittleEndian.PutUint32(body[i*width:], token)
			}
			dst[start], dst[start+1], dst[start+2] = byte(binary32NarrowRows), byte(width), byte(correctionBits)
			binary.LittleEndian.PutUint32(dst[start+3:], low)
			return dst[:start+narrowHeader+width*len(words)], true
		}
	}
	dst[start], dst[start+1] = byte(binary32Rows), 1
	body := dst[start+header:]
	if used == 0 {
		// There is no correction stream in the wire format in this case.
		dst[start+1] = 0
		for i := range words {
			at := start + rawHeader + 4*i
			copy(dst[at:at+4], body[5*i:5*i+4])
		}
	} else if narrow {
		copy(dst[start+rawHeader:], body)
	}
	return dst[:start+rawHeader+binary32RowWidth(used)*len(words)], true
}

func binary32TokenWidth(low, high uint32, used byte) (width, correctionBits int) {
	correctionBits = bits.Len8(used)
	return (bits.Len32(high-low) + correctionBits + 7) / 8, correctionBits
}

func binary32RowWidth(used byte) int {
	if used == 0 {
		return 4
	}
	return 5
}

func readPrefixBinary32(r *reader, dst []uint64) {
	width, hasCorrection := int(r.byte()), int(r.byte())
	prefixBytes := r.take(4)
	if r.bad || width < 1 || width > 3 || hasCorrection > 1 {
		r.bad = true
		return
	}
	prefix := binary.LittleEndian.Uint32(prefixBytes)
	mask := uint32(1)<<(8*width) - 1
	if prefix&mask != 0 {
		r.bad = true
		return
	}
	readWordsWidth(r, dst, width+hasCorrection, false)
	if r.bad {
		return
	}
	for i, word := range dst {
		code := prefix | uint32(word)&mask
		if code&0x7f800000 == 0x7f800000 {
			r.bad = true
			return
		}
		dst[i] = restoreBinary32(code, byte(word>>(8*width)))
	}
}

func readNarrowBinary32(r *reader, dst []uint64) {
	width, correctionBits := int(r.byte()), int(r.byte())
	baseBytes := r.take(4)
	if r.bad || width < 1 || width > 4 || correctionBits > 8 || correctionBits > 8*width {
		r.bad = true
		return
	}
	base := uint64(binary.LittleEndian.Uint32(baseBytes))
	readWordsWidth(r, dst, width, false)
	if r.bad {
		return
	}
	mask := (uint64(1) << correctionBits) - 1
	for i, token := range dst {
		code := base + (token >> correctionBits)
		if code > math.MaxUint32 || uint32(code)&0x7f800000 == 0x7f800000 {
			r.bad = true
			return
		}
		dst[i] = restoreBinary32(uint32(code), byte(token&mask))
	}
}

// Same bytes as the row layout, with all corrections at the end.
func (e *Encoder) appendBinary32RawSplit(dst []byte, hasCorrections bool) []byte {
	dst = append(dst, byte(binary32RawSplit), 0)
	if hasCorrections {
		dst[len(dst)-1] = 1
	}
	for _, word := range e.values {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(word))
	}
	if hasCorrections {
		dst = append(dst, e.adjustments...)
	}
	return dst
}

func readRawBinary32(r *reader, dst []uint64, format mode) {
	flag := int(r.byte())
	if r.bad || flag > 1 {
		r.bad = true
		return
	}
	values := r.take((4 + flag) * len(dst))
	if r.bad {
		return
	}
	valueStep, correctionStart, correctionStep := 4, 4*len(dst), 1
	if flag != 0 && format == binary32Rows {
		valueStep, correctionStart, correctionStep = 5, 4, 5
	}
	for i := range dst {
		var correction byte
		if flag != 0 {
			correction = values[correctionStart+i*correctionStep]
		}
		base := binary.LittleEndian.Uint32(values[i*valueStep:])
		if base&0x7f800000 == 0x7f800000 {
			r.bad = true
			return
		}
		dst[i] = restoreBinary32(base, correction)
	}
}

func restoreBinary32(base uint32, correction byte) uint64 {
	promoted := math.Float64bits(float64(math.Float32frombits(base)))
	return promoted + unzigzag(uint64(correction))
}

func binary32Adjustment(word uint64) (uint32, byte, bool) {
	base := float32(math.Float64frombits(word))
	code := math.Float32bits(base)
	if code&0x7f800000 == 0x7f800000 {
		return 0, 0, false
	}
	difference := zigzag(word - math.Float64bits(float64(base)))
	return code, byte(difference), difference <= math.MaxUint8
}

func readBinary32(r *reader, dst []uint64) {
	width := int(r.byte())
	if width > 8 {
		r.bad = true
		return
	}
	readPrediction(r, dst, 1<<previousXOR)
	if r.bad {
		return
	}
	packed := r.take((width*len(dst) + 7) / 8)
	if r.bad || (width != 0 && !validBitmap(packed, width*len(dst))) {
		r.bad = true
		return
	}
	mask := (uint16(1) << width) - 1
	var register uint16
	var pending, next int
	for i, base := range dst {
		if base > math.MaxUint32 || uint32(base)&0x7f800000 == 0x7f800000 {
			r.bad = true
			return
		}
		if pending < width {
			register |= uint16(packed[next]) << pending
			next++
			pending += 8
		}
		dst[i] = restoreBinary32(uint32(base), byte(register&mask))
		register >>= width
		pending -= width
	}
}
