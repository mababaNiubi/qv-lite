package main

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

const (
	layeredRaw byte = iota
	layeredFOR
	layeredD1
	layeredD2
	layeredLag
	layeredLagXOR
	layeredAuto
)

type layeredTickOptions struct {
	decimals  uint8
	tileRows  int
	period    int
	mode      byte
	planes    bool
	correct   bool
	splitHigh bool
}

// Differences use modulo 2^64 arithmetic. ZigZag maps the signed view of a
// difference to a width-friendly symbol and is reversed before adding it back.
func layeredResidual(mode byte, v []uint64, i int, base uint64, period int) uint64 {
	switch mode {
	case layeredFOR:
		return v[i] - base
	case layeredD1:
		return residual(integerColumn, deltaOne, v, i, 0, 0)
	case layeredD2:
		return residual(integerColumn, deltaTwo, v, i, 0, 0)
	case layeredLag:
		return tsdb.ZigZagEncode(int64(v[i] - v[i-period]))
	default:
		return v[i] ^ v[i-period]
	}
}

func layeredSeeds(mode byte, period, rows int) int {
	switch mode {
	case layeredD1:
		return 1
	case layeredD2:
		return min(2, rows)
	case layeredLag, layeredLagXOR:
		return period
	default:
		return 0
	}
}

func layeredMode(v []uint64, base uint64, period int) byte {
	best, bestCost := byte(layeredD1), math.MaxInt
	for _, mode := range []byte{layeredD1, layeredFOR, layeredD2, layeredLag} {
		if mode == layeredLag && (period < 1 || len(v)/period < 3) {
			continue
		}
		first := layeredSeeds(mode, period, len(v))
		count, total := 0, 0
		// Three short windows preserve local neighbors and sample across the tile.
		for window := 0; window < 3; window++ {
			width := min(16, len(v)-first)
			start := first + window*(len(v)-first-width)/2
			for i := start; i < start+width; i++ {
				total += (bits.Len64(layeredResidual(mode, v, i, base, period)) + 7) / 8
				count++
			}
		}
		cost := 8 * max(1, first)
		if count > 0 {
			cost += total * (len(v) - first) / count
		}
		if cost < bestCost {
			best, bestCost = mode, cost
		}
	}
	return best
}

func nearestLayeredTick(word uint64, scale float64) (uint64, uint64, bool) {
	product := math.Float64frombits(word) * scale
	if !(product > -0x1p62 && product < 0x1p62) {
		return 0, 0, false
	}
	q := int64(math.Round(product))
	return uint64(q), word ^ math.Float64bits(float64(q)/scale), true
}

func layeredWidth(values []uint64, splitHigh bool) (width, patches, size int) {
	var histogram [9]int
	for _, v := range values {
		histogram[(bits.Len64(v)+7)/8]++
	}
	fit := 0
	width, size = 8, len(values)*8
	for i, n := range histogram[:8] {
		fit += n
		misses := len(values) - fit
		cost := len(values)*i + misses*10
		if splitHigh {
			// Price each high suffix at the upper end of its byte-width bucket.
			cost = len(values) * i
			for w := i + 1; w < len(histogram); w++ {
				cost += histogram[w] * (2 + (8*(w-i)+6)/7)
			}
		}
		if cost < size {
			size, width, patches = cost, i, misses
		}
	}
	return width, patches, size
}

func appendLayeredRaw(dst []byte, words []uint64) []byte {
	dst = append(dst, layeredRaw)
	for _, word := range words {
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst
}

// Each tile stores its seeds, fixed-width residuals, wide residual patches,
// then the source-float corrections. Raw tiles bound worst-case output.
func newLayeredTickCodec(name string, options layeredTickOptions) floatProbeCodec {
	scale := decimalScales[options.decimals]
	var out, corrections []byte
	var ticks, residuals []uint64
	var decoded column

	encode := func(f fixture) ([]byte, error) {
		out = append(out[:0], options.decimals)
		for start := 0; start < f.rows(); start += options.tileRows {
			words := f.words[start:min(start+options.tileRows, f.rows())]
			ticks = grow(ticks, len(words))
			corrections = corrections[:0]
			lastCorrection, count := -1, 0
			base := uint64(0)
			raw := false
			mode := options.mode
			if mode == layeredLagXOR {
				if options.period < 1 || len(words)/options.period < 2 {
					out = appendLayeredRaw(out, words)
					continue
				}
				copy(ticks, words)
			} else {
				for i, word := range words {
					q, correction, ok := nearestLayeredTick(word, scale)
					if !ok || (correction != 0 && !options.correct) {
						raw = true
						break
					}
					ticks[i] = q
					if i == 0 || int64(q) < int64(base) {
						base = q
					}
					if correction != 0 {
						corrections = binary.AppendUvarint(corrections, uint64(i-lastCorrection))
						corrections = binary.AppendUvarint(corrections, correction)
						lastCorrection, count = i, count+1
					}
				}
			}
			if raw {
				out = appendLayeredRaw(out, words)
				continue
			}
			period := options.period
			if mode == layeredAuto {
				mode = layeredMode(ticks, base, period)
			}
			if mode == layeredLag && (period < 1 || len(words)/period < 2) {
				mode = layeredD1
			}
			first := layeredSeeds(mode, period, len(words))
			residuals = grow(residuals, len(words)-first)
			for i := range residuals {
				residuals[i] = layeredResidual(mode, ticks, i+first, base, period)
			}
			width, patches, residualBytes := layeredWidth(residuals, options.splitHigh)
			header := 2 + 2 + 2 // mode, width, patch count, correction count
			seedBytes := first * 8
			switch mode {
			case layeredFOR:
				seedBytes = 8
			case layeredLag, layeredLagXOR:
				header += 2
			}
			if header+seedBytes+residualBytes+len(corrections) >= 1+8*len(words) {
				out = appendLayeredRaw(out, words)
				continue
			}
			out = append(out, mode, byte(width))
			out = binary.LittleEndian.AppendUint16(out, uint16(patches))
			out = binary.LittleEndian.AppendUint16(out, uint16(count))
			switch mode {
			case layeredFOR:
				out = binary.LittleEndian.AppendUint64(out, base)
			case layeredLag, layeredLagXOR:
				out = binary.LittleEndian.AppendUint16(out, uint16(period))
			}
			for _, seed := range ticks[:first] {
				out = binary.LittleEndian.AppendUint64(out, seed)
			}
			for i, v := range residuals {
				if bits.Len64(v) > width*8 {
					ticks[i+first], residuals[i] = v, 0
					if options.splitHigh {
						ticks[i+first] = v >> (width * 8)
						residuals[i] = v & ((uint64(1) << (width * 8)) - 1)
					}
				} else {
					ticks[i+first] = 0
				}
			}
			if options.planes && width > 1 {
				out = appendBytePlanes(out, residuals, width)
			} else {
				for _, v := range residuals {
					out = appendFrontTailWord(out, v, width)
				}
			}
			for i, v := range ticks[first:] {
				if v != 0 {
					out = binary.LittleEndian.AppendUint16(out, uint16(i))
					if options.splitHigh {
						out = binary.AppendUvarint(out, v)
					} else {
						out = binary.LittleEndian.AppendUint64(out, v)
					}
				}
			}
			out = append(out, corrections...)
		}
		return out, nil
	}
	decode := func(b []byte, rows int) (column, error) {
		r := byteReader{b: b}
		precision := int(r.octet())
		if rows < 1 || rows > maxRows || precision >= len(decimalScales) {
			return column{}, errBlock
		}
		decoded.kind = floatColumn
		decoded = decoded.resize(rows)
		for start := 0; start < rows; start += options.tileRows {
			tile := decoded.words[start:min(start+options.tileRows, rows)]
			if !decodeLayeredTicks(&r, tile, decimalScales[precision], options.planes, options.splitHigh) {
				return column{}, errBlock
			}
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}
	return floatProbeCodec{name: name, encode: encode, decode: decode}
}

func decodeLayeredTicks(r *byteReader, tile []uint64, scale float64, planes, splitHigh bool) bool {
	mode := r.octet()
	if mode == layeredRaw {
		for i := range tile {
			tile[i] = r.word()
		}
		return r.err == nil
	}
	width := int(r.octet())
	header := r.take(4)
	if mode > layeredLagXOR || width > 8 || header == nil {
		return false
	}
	patches, corrections := int(binary.LittleEndian.Uint16(header)), int(binary.LittleEndian.Uint16(header[2:]))
	var base uint64
	period := 0
	switch mode {
	case layeredFOR:
		base = r.word()
	case layeredLag, layeredLagXOR:
		b := r.take(2)
		if b == nil {
			return false
		}
		period = int(binary.LittleEndian.Uint16(b))
		if period < 1 || period >= len(tile) || (mode == layeredLagXOR && corrections != 0) {
			return false
		}
	}
	first := layeredSeeds(mode, period, len(tile))
	for i := range first {
		tile[i] = r.word()
	}
	values := tile[first:]
	data := r.take(width * len(values))
	if data == nil || patches > len(values) || corrections > len(tile) || (width == 8 && patches != 0) {
		return false
	}
	for i := range values {
		if planes && width > 1 {
			var v uint64
			for plane := range width {
				v |= uint64(data[plane*len(values)+i]) << (8 * plane)
			}
			values[i] = v
		} else {
			values[i] = readFrontTailWord(data[i*width : (i+1)*width])
		}
	}
	last := -1
	for range patches {
		p := r.take(2)
		if p == nil {
			return false
		}
		i := int(binary.LittleEndian.Uint16(p))
		if i <= last || i >= len(values) {
			return false
		}
		last = i
		if splitHigh {
			high := r.uvarint()
			if high == 0 || bits.Len64(high) > 64-width*8 {
				return false
			}
			values[i] |= high << (width * 8)
		} else {
			v := r.word()
			if values[i] != 0 || bits.Len64(v) <= width*8 {
				return false
			}
			values[i] = v
		}
	}
	for j := range values {
		i := first + j
		v := values[j]
		switch mode {
		case layeredFOR:
			tile[i] = base + v
		case layeredD1:
			tile[i] = tile[i-1] + uint64(tsdb.ZigZagDecode(v))
		case layeredD2:
			tile[i] = 2*tile[i-1] - tile[i-2] + uint64(tsdb.ZigZagDecode(v))
		case layeredLag:
			tile[i] = tile[i-period] + uint64(tsdb.ZigZagDecode(v))
		case layeredLagXOR:
			tile[i] = tile[i-period] ^ v
		}
	}
	if mode == layeredLagXOR {
		return r.err == nil
	}
	for i, q := range tile {
		tile[i] = math.Float64bits(float64(int64(q)) / scale)
	}
	last = -1
	for range corrections {
		gap, correction := r.uvarint(), r.uvarint()
		if gap == 0 || gap > uint64(len(tile)-1-last) || correction == 0 {
			return false
		}
		last += int(gap)
		tile[last] ^= correction
	}
	return r.err == nil
}
