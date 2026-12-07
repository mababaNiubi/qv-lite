package main

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

type transform byte

const (
	rawWords transform = iota
	frameOfReference
	deltaOne
	deltaTwo
	linearResidual
	windowXOR
	affineTile
	runTile
)

const streamVByte = 9

var decimalScales = [...]float64{1, 10, 100, 1000, 10000, 100000, 1000000}

func ordered(v uint64) uint64 {
	return v ^ (uint64(int64(v)>>63) | 1<<63)
}

func unordered(v uint64) uint64 {
	return v ^ (uint64(int64(^v)>>63) | 1<<63)
}

func scaledWord(word uint64, multiplier float64) (uint64, bool) {
	x := math.Float64frombits(word) * multiplier
	if !(x > -0x1p62 && x < 0x1p62) {
		return 0, false
	}
	v := int64(math.Round(x))
	return uint64(v), math.Float64bits(float64(v)/multiplier) == word
}

func (e *twoStage) tryDecimal(words []uint64) byte {
	step := max(1, len(words)/50)
	for k, multiplier := range decimalScales {
		match := true
		for i := 0; i < len(words); i += step {
			if _, match = scaledWord(words[i], multiplier); !match {
				break
			}
		}
		if !match {
			continue
		}
		e.scaled = grow(e.scaled, len(words))
		for i, word := range words {
			if e.scaled[i], match = scaledWord(word, multiplier); !match {
				break
			}
		}
		if match {
			return byte(k)
		}
	}
	return noScale
}

func (e *twoStage) encodeNumeric(kind columnType, words []uint64) (stageOne, byte) {
	if kind == integerColumn && e.entropyGate && likelyIncompressible(words) {
		for _, word := range words {
			e.main = binary.LittleEndian.AppendUint64(e.main, word)
		}
		return numericRaw, noScale
	}
	// A whole-block affine sequence takes 17 control bytes regardless of tile size.
	if step, ok := affine(words); ok {
		e.control = append(e.control, byte(affineTile)|0x80)
		e.control = binary.LittleEndian.AppendUint64(e.control, words[0])
		e.control = binary.LittleEndian.AppendUint64(e.control, step)
		return numericTiles, noScale
	}
	if kind != timestampColumn && e.tryNumericDictionary(words) {
		return numericDictionary, noScale
	}
	if kind == timestampColumn && e.timeScale {
		if divisor := e.tryScaleTimestamps(words); divisor > 1 {
			e.control = binary.LittleEndian.AppendUint64(e.control, words[0])
			e.control = binary.AppendUvarint(e.control, divisor)
			e.encodeTiles(kind, e.scaled)
			return timestampScaled, noScale
		}
	}
	if kind == floatColumn && e.decimalTiles {
		for start := 0; start < len(words); start += e.tileRows {
			tile := words[start:min(start+e.tileRows, len(words))]
			scale := e.tryDecimal(tile)
			e.control = append(e.control, scale)
			if scale == noScale {
				e.encodeTile(floatColumn, tile)
			} else {
				e.encodeTile(integerColumn, e.scaled)
			}
		}
		return floatMixedTiles, noScale
	}
	scale := byte(noScale)
	if kind == floatColumn {
		scale = e.tryDecimal(words)
		if scale != noScale {
			kind, words = integerColumn, e.scaled
		}
	}
	e.encodeTiles(kind, words)
	return numericTiles, scale
}

func (e *twoStage) encodeTiles(kind columnType, words []uint64) {
	for start := 0; start < len(words); start += e.tileRows {
		e.encodeTile(kind, words[start:min(start+e.tileRows, len(words))])
	}
}

func (e *twoStage) tryScaleTimestamps(words []uint64) uint64 {
	// Probe the common decimal factor, then verify the exact quotient at each
	// row. Unsigned subtraction preserves the span of signed timestamps.
	base, divisor := words[0], uint64(1_000_000_000_000)
	for i := 1; i < len(words); i += max(1, len(words)/50) {
		word := words[i]
		if int64(word) < int64(base) {
			return 1
		}
		for (word-base)%divisor != 0 {
			divisor /= 10
			if divisor == 1 {
				return 1
			}
		}
	}
	e.scaled = grow(e.scaled, len(words))
	for i, word := range words {
		offset := word - base
		value := offset / divisor
		if int64(word) < int64(base) || value*divisor != offset {
			return 1
		}
		e.scaled[i] = value
	}
	return divisor
}

func likelyIncompressible(words []uint64) bool {
	const probes = 64
	if len(words) < 1024 {
		return false
	}
	// Require high occupancy in every sampled byte plane and frequent sign
	// changes to avoid skipping narrow values and ordered full-width walks.
	var seen [8][4]uint64
	flips := 0
	for i := 0; i < probes; i++ {
		row := i * len(words) / probes
		word := words[row]
		if (word^words[row+1])>>63 != 0 {
			flips++
		}
		for plane := range seen {
			v := byte(word >> (8 * plane))
			seen[plane][v/64] |= uint64(1) << (v % 64)
		}
	}
	if flips < 20 {
		return false
	}
	for _, plane := range seen {
		unique := 0
		for _, mask := range plane {
			unique += bits.OnesCount64(mask)
		}
		if unique < 48 {
			return false
		}
	}
	return true
}

func affine(words []uint64) (uint64, bool) {
	if len(words) == 1 {
		return 0, true
	}
	step := words[1] - words[0]
	if words[len(words)-1]-words[0] != uint64(len(words)-1)*step {
		return 0, false
	}
	for i := 2; i < len(words); i++ {
		if words[i]-words[i-1] != step {
			return 0, false
		}
	}
	return step, true
}

func (e *twoStage) tryNumericDictionary(words []uint64) bool {
	if len(words) < 32 {
		return false
	}
	dict := e.numericDict
	clear(dict)
	stride := max(1, len(words)/50)
	for i := 0; i < len(words); i += stride {
		dict[words[i]] = 0
	}
	if len(dict)*3 > (len(words)+stride-1)/stride*2 {
		return false
	}
	clear(dict)
	for _, word := range words {
		id, ok := dict[word]
		if !ok {
			if len(dict) == 256 {
				e.control, e.main = e.control[:0], e.main[:0]
				return false
			}
			id = byte(len(dict))
			dict[word] = id
			e.control = binary.LittleEndian.AppendUint64(e.control, word)
		}
		e.main = append(e.main, id)
	}
	if len(dict) <= 16 && !e.byteIDs {
		packIDs(e.main)
		e.main = e.main[:(len(words)+1)/2]
	}
	return true
}

// packIDs compacts IDs in place, keeping the unused high nibble zero.
func packIDs(ids []byte) {
	for i := 1; i < len(ids); i += 2 {
		ids[i/2] = ids[i-1] | ids[i]<<4
	}
	if len(ids)%2 != 0 {
		ids[len(ids)/2] = ids[len(ids)-1]
	}
}

func dictionaryID(ids []byte, row int, packed bool) int {
	if packed {
		return int(ids[row/2]>>(4*(row%2))) & 15
	}
	return int(ids[row])
}

func (e *twoStage) encodeTile(kind columnType, words []uint64) {
	if step, ok := affine(words); ok {
		e.control = append(e.control, byte(affineTile))
		e.control = binary.LittleEndian.AppendUint64(e.control, words[0])
		e.control = binary.LittleEndian.AppendUint64(e.control, step)
		return
	}
	stride := max(1, len(words)/50)
	if e.fullScan {
		stride = 1
	}
	if kind != timestampColumn && e.tryRuns(words, stride) {
		return
	}
	mode, base, step := chooseTransform(kind, words, stride)
	residuals := words
	if mode != rawWords {
		e.residuals = grow(e.residuals, len(words))
		residuals = e.residuals
		if mode == frameOfReference {
			// The sample can miss the minimum. Find it before writing the tile.
			for _, v := range words {
				if int64(v) < int64(base) {
					base = v
				}
			}
		}
	}
	e.control = append(e.control, byte(mode))
	meta := len(e.control)
	e.control = append(e.control, 0)
	if mode != rawWords && mode != windowXOR {
		e.control = binary.LittleEndian.AppendUint64(e.control, base)
	}
	if mode == linearResidual {
		e.control = binary.LittleEndian.AppendUint64(e.control, step)
	}
	if mode == windowXOR {
		start := len(e.control)
		e.control = append(e.control, make([]byte, (len(words)*3+7)/8)...)
		indices := e.control[start:]
		for i := range words {
			v, index := closestXOR(words, i)
			residuals[i] = v
			bit := i * 3
			indices[bit/8] |= byte(index << (bit % 8))
			if bit%8 > 5 {
				indices[bit/8+1] |= byte(index >> (8 - bit%8))
			}
		}
	} else if mode != rawWords {
		for i := range words {
			residuals[i] = residual(kind, mode, words, i, base, step)
		}
	}
	width, patches := chooseWidth(residuals, kind == timestampColumn && mode == deltaOne)
	e.control[meta] = byte(width)
	if width == streamVByte {
		e.writeVByte(residuals)
		return
	}
	if width == 0 {
		start := len(e.main)
		e.main = append(e.main, make([]byte, (len(residuals)+1)/2)...)
		for i, v := range residuals {
			e.main[start+i/2] |= byte(v << (4 * (i % 2)))
		}
		return
	}
	e.control = binary.AppendUvarint(e.control, uint64(patches))
	if patches != 0 {
		if mode == rawWords {
			e.residuals = append(e.residuals[:0], words...)
			residuals = e.residuals
		}
		// Apply patches to the residuals before inverse prediction on decode.
		for i, v := range residuals {
			if v>>(8*width) != 0 {
				e.patch = binary.LittleEndian.AppendUint16(e.patch, uint16(i))
				e.patch = binary.LittleEndian.AppendUint64(e.patch, v)
				residuals[i] = 0
			}
		}
	}
	e.main = appendBytePlanes(e.main, residuals, width)
}

func (e *twoStage) tryRuns(words []uint64, stride int) bool {
	repeats, probes := 0, 0
	for i := 1; i < len(words); i += stride {
		probes++
		if words[i] == words[i-1] {
			repeats++
		}
	}
	if repeats*2 <= probes {
		return false
	}
	c0, m0 := len(e.control), len(e.main)
	e.control = append(e.control, byte(runTile))
	for start := 0; start < len(words); {
		end := start + 1
		for end < len(words) && words[end] == words[start] {
			end++
		}
		e.control = binary.AppendUvarint(e.control, uint64(end-start))
		e.main = binary.LittleEndian.AppendUint64(e.main, words[start])
		start = end
	}
	if len(e.control)-c0+len(e.main)-m0 >= len(words)/2 {
		e.control, e.main = e.control[:c0], e.main[:m0]
		return false
	}
	return true
}

func chooseTransform(kind columnType, words []uint64, stride int) (transform, uint64, uint64) {
	base := words[0]
	for i := 0; i < len(words); i += stride {
		if int64(words[i]) < int64(base) {
			base = words[i]
		}
	}
	step := uint64(0)
	if kind == timestampColumn {
		step = (words[len(words)-1] - words[0]) / uint64(len(words)-1)
	}
	best, bestCost, reference := rawWords, math.MaxInt, uint64(0)
	for _, mode := range [...]transform{rawWords, frameOfReference, deltaOne, deltaTwo, linearResidual, windowXOR} {
		if (mode == frameOfReference && kind == floatColumn) ||
			(mode == linearResidual && kind != timestampColumn) || (mode == windowXOR && kind != floatColumn) {
			continue
		}
		anchor := words[0]
		if mode == frameOfReference {
			anchor = base
		}
		cost := 0
		for i := 2; i < len(words); i += stride {
			v := residual(kind, mode, words, i, anchor, step)
			if mode == rawWords && kind == floatColumn {
				// Adjacent shared bytes estimate the redundant planes of raw floats.
				v ^= words[i-1]
			}
			cost += bits.Len64(v)
			if mode == windowXOR {
				cost += 3
			}
		}
		if mode != rawWords && mode != frameOfReference {
			cost += 8 // prefer the simpler route on close samples
		}
		if cost < bestCost {
			best, bestCost, reference = mode, cost, anchor
		}
	}
	return best, reference, step
}

func residual(kind columnType, mode transform, words []uint64, i int, base, step uint64) uint64 {
	v := words[i]
	switch mode {
	case frameOfReference:
		return v - base
	case deltaOne, deltaTwo:
		if i == 0 {
			return 0
		}
		prev := words[i-1]
		if kind == floatColumn {
			v, prev = ordered(v), ordered(prev)
		}
		delta := v - prev
		if mode == deltaTwo && i >= 2 {
			older := words[i-2]
			if kind == floatColumn {
				older = ordered(older)
			}
			delta -= prev - older
		}
		return tsdb.ZigZagEncode(int64(delta))
	case linearResidual:
		return tsdb.ZigZagEncode(int64(v - (base + uint64(i)*step)))
	case windowXOR:
		v, _ = closestXOR(words, i)
	}
	return v
}

func closestXOR(words []uint64, i int) (uint64, int) {
	if i == 0 {
		return words[0], 0
	}
	best, index := words[i]^words[i-1], 0
	for j := 1; j < min(i, 8) && best != 0; j++ {
		if v := words[i] ^ words[i-j-1]; v < best {
			best, index = v, j
		}
	}
	return best, index
}

func chooseWidth(values []uint64, vbyte bool) (int, int) {
	var histogram [9]int
	var maximum uint64
	for _, v := range values {
		maximum |= v
		histogram[(bits.Len64(v)+7)/8]++
	}
	if maximum <= 15 {
		return 0, 0
	}
	n := len(values)
	best, size, patchCount := 8, 8*n, 0
	fit := histogram[0]
	for w := 1; w <= 4; w++ {
		fit += histogram[w]
		if w == 3 {
			continue
		}
		patches := n - fit
		if cost := w*n + patches*10; patches*50 <= n && cost < size {
			best, size, patchCount = w, cost, patches
		}
	}
	if vbyte {
		cost := (n+3)/4 + histogram[0] + histogram[1] + 2*histogram[2] +
			4*(histogram[3]+histogram[4]) + 8*(histogram[5]+histogram[6]+histogram[7]+histogram[8])
		if cost*10 < size*9 {
			return streamVByte, 0
		}
	}
	return best, patchCount
}

func appendBytePlanes(dst []byte, values []uint64, width int) []byte {
	n := len(values)
	start := len(dst)
	dst = append(dst, make([]byte, n*width)...)
	for plane := 0; plane < width; plane++ {
		out := dst[start+plane*n : start+(plane+1)*n]
		for i, v := range values {
			out[i] = byte(v >> (8 * plane))
		}
	}
	return dst
}

func (e *twoStage) writeVByte(values []uint64) {
	start := len(e.control)
	e.control = append(e.control, make([]byte, (len(values)+3)/4)...)
	for i, v := range values {
		code := 0
		switch {
		case v > math.MaxUint32:
			code = 3
			e.main = binary.LittleEndian.AppendUint64(e.main, v)
		case v > math.MaxUint16:
			code = 2
			e.main = binary.LittleEndian.AppendUint32(e.main, uint32(v))
		case v > math.MaxUint8:
			code = 1
			e.main = binary.LittleEndian.AppendUint16(e.main, uint16(v))
		default:
			e.main = append(e.main, byte(v))
		}
		e.control[start+i/4] |= byte(code << (2 * (i % 4)))
	}
}

func (e *twoStage) decodeNumeric(codec stageOne, tileRows int, scale byte, control, main, patch *byteReader) bool {
	words := e.output.words
	if codec == numericRaw {
		data := main.take(8 * len(words))
		if data == nil || e.output.kind != integerColumn {
			return false
		}
		for i := range words {
			words[i] = binary.LittleEndian.Uint64(data[i*8:])
		}
		return true
	}
	if codec == numericDictionary {
		dictionary := control.take(len(control.b))
		count := len(dictionary) / 8
		if count < 1 || count > 256 || len(dictionary)%8 != 0 {
			return false
		}
		size := len(words)
		packed := count <= 16 && len(main.b) != size
		if packed {
			size = (size + 1) / 2
		}
		ids := main.take(size)
		if ids == nil {
			return false
		}
		for i := range words {
			id := dictionaryID(ids, i, packed)
			if id >= count {
				return false
			}
			words[i] = binary.LittleEndian.Uint64(dictionary[id*8:])
		}
		return true
	}
	var base, divisor uint64
	switch codec {
	case timestampScaled:
		base, divisor = control.word(), control.uvarint()
		if e.output.kind != timestampColumn || divisor < 2 {
			return false
		}
	case floatMixedTiles:
		if e.output.kind != floatColumn {
			return false
		}
	case numericTiles:
	default:
		return false
	}
	if codec == numericTiles && len(control.b) == 17 && control.b[0] == byte(affineTile)|0x80 {
		control.octet()
		fillAffine(words, control.word(), control.word())
		return scale == noScale
	}
	for offset := 0; offset < len(words); offset += tileRows {
		out := words[offset:min(offset+tileRows, len(words))]
		if codec == floatMixedTiles {
			scale = control.octet()
			if scale != noScale && int(scale) >= len(decimalScales) {
				return false
			}
		}
		if !decodeTile(out, e.output.kind == floatColumn && scale == noScale, control, main, patch) {
			return false
		}
		if scale != noScale {
			multiplier := decimalScales[scale]
			for i, word := range out {
				out[i] = math.Float64bits(float64(int64(word)) / multiplier)
			}
		}
		if divisor != 0 {
			for i, word := range out {
				out[i] = base + word*divisor
			}
		}
	}
	return true
}

func fillAffine(out []uint64, v, step uint64) {
	for i := range out {
		out[i] = v
		v += step
	}
}

func decodeTile(out []uint64, float bool, control, main, patch *byteReader) bool {
	mode := transform(control.octet())
	switch mode {
	case affineTile:
		fillAffine(out, control.word(), control.word())
		return control.err == nil
	case runTile:
		for start := 0; start < len(out); {
			n := control.uvarint()
			if n == 0 || n > uint64(len(out)-start) {
				return false
			}
			end := start + int(n)
			fillAffine(out[start:end], main.word(), 0)
			start = end
		}
		return main.err == nil
	}
	if mode > windowXOR {
		return false
	}
	width := int(control.octet())
	var base, step uint64
	if mode != rawWords && mode != windowXOR {
		base = control.word()
	}
	if mode == linearResidual {
		step = control.word()
	}
	var indices []byte
	if mode == windowXOR {
		indices = control.take((len(out)*3 + 7) / 8)
		if indices == nil {
			return false
		}
	}
	if !readResiduals(out, width, control, main, patch) {
		return false
	}
	switch mode {
	case frameOfReference:
		for i := range out {
			out[i] += base
		}
	case deltaOne, deltaTwo:
		if float {
			base = ordered(base)
		}
		for i, v := range out {
			delta := uint64(tsdb.ZigZagDecode(v))
			if i >= 2 && mode == deltaTwo {
				delta += step
			}
			step = delta
			base += delta
			out[i] = base
			if float {
				out[i] = unordered(base)
			}
		}
	case linearResidual:
		for i, v := range out {
			out[i] = base + uint64(tsdb.ZigZagDecode(v))
			base += step
		}
	case windowXOR:
		for i := 1; i < len(out); i++ {
			bit := i * 3
			id := int(indices[bit/8] >> (bit % 8))
			if bit%8 > 5 {
				id |= int(indices[bit/8+1]) << (8 - bit%8)
			}
			previous := i - (id & 7) - 1
			if previous < 0 {
				return false
			}
			out[i] ^= out[previous]
		}
	}
	return control.err == nil
}

func readResiduals(out []uint64, width int, control, main, patch *byteReader) bool {
	switch width {
	case 0:
		data := main.take((len(out) + 1) / 2)
		if data == nil {
			return false
		}
		for i := range out {
			out[i] = uint64(data[i/2]>>(4*(i%2))) & 15
		}
	case streamVByte:
		codes := control.take((len(out) + 3) / 4)
		if codes == nil {
			return false
		}
		for i := range out {
			w := 1 << (codes[i/4] >> (2 * (i % 4)) & 3)
			b := main.take(w)
			if b == nil {
				return false
			}
			var v uint64
			for j, x := range b {
				v |= uint64(x) << (8 * j)
			}
			out[i] = v
		}
	case 1, 2, 4, 8:
		count := control.uvarint()
		data := main.take(len(out) * width)
		if data == nil || count > uint64(len(out)) {
			return false
		}
		for i, b := range data[:len(out)] {
			out[i] = uint64(b)
		}
		for plane := 1; plane < width; plane++ {
			for i, b := range data[plane*len(out) : (plane+1)*len(out)] {
				out[i] |= uint64(b) << (8 * plane)
			}
		}
		for j := uint64(0); j < count; j++ {
			b := patch.take(10)
			if b == nil {
				return false
			}
			row := int(binary.LittleEndian.Uint16(b))
			if row >= len(out) {
				return false
			}
			out[row] = binary.LittleEndian.Uint64(b[2:])
		}
	default:
		return false
	}
	return true
}
