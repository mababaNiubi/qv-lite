package columncodec

import (
	"encoding/binary"
	"math"
	"slices"
)

const tickBound int64 = 1 << 62

func validTick(q uint64) bool {
	v := int64(q)
	return v > -tickBound && v < tickBound
}

// DecodeDenseFrameTicks 专供合并路径使用：当稠密 Float64 列全部瓦片均为指定 places 的
// frameTicks（或可精确转换为该 places 整数刻度的 constant）时，直接解出整数刻度 q，
// 跳过 readFrameTicks 的浮点除法与后续重编码时的 fillFrameTicks 往返。
//
// 返回值约定：
//   - (true, nil)：已完整解出所有行的整数刻度，且每个刻度均在 (-2^62, 2^62) 内；
//   - (false, nil)：遇到其他编码模式、精度不匹配、NaN/-0.0 或超界刻度，调用方应回退 DecodeDenseWords；
//   - (false, ErrFormat)：载荷头部或字节布局损坏。
func DecodeDenseFrameTicks(data []byte, places uint8, dst []uint64) (bool, error) {
	if places > 19 || len(data) < len(magic) || len(data) > maxBlockBytes || string(data[:len(magic)]) != magic {
		return false, ErrFormat
	}
	r := reader{data: data[len(magic):]}
	if Kind(r.byte()) != Float64 || r.byte() != 0 {
		return false, ErrFormat
	}
	rows, tileRows := r.count(MaxRows), r.count(maxTileRows)
	if r.bad || rows != len(dst) || tileRows < 1 {
		return false, ErrFormat
	}
	scale := math.Pow10(int(places))
	for first := 0; first < rows; first += tileRows {
		tile := dst[first:min(first+tileRows, rows)]
		tag := mode(r.byte())
		if r.bad {
			return false, ErrFormat
		}
		switch tag {
		case constant:
			word := r.word()
			if r.bad {
				return false, ErrFormat
			}
			q, ok := exactFrameTick(word, scale)
			if !ok {
				return false, nil
			}
			for i := range tile {
				tile[i] = q
			}
		case frameTicks:
			ok := readFrameTickValues(&r, places, tile)
			if r.bad {
				return false, ErrFormat
			}
			if !ok {
				return false, nil
			}
		default:
			return false, nil
		}
	}
	if len(r.data) != 0 {
		return false, ErrFormat
	}
	return true, nil
}

func readFrameTickValues(r *reader, wantPlaces byte, dst []uint64) bool {
	places, layout := r.byte(), r.byte()
	var q uint64
	if layout&frameNarrowBase != 0 {
		layout &^= frameNarrowBase
		data := r.take(2)
		if r.bad || layout == frameOffset8 || layout == frameOffset16 {
			r.bad = true
			return false
		}
		q = uint64(int64(int16(binary.LittleEndian.Uint16(data))))
	} else {
		q = unzigzag(r.uvarint())
	}
	if r.bad || places > 19 || len(dst) < 2 {
		r.bad = true
		return false
	}
	if places != wantPlaces || !validTick(q) {
		return false
	}
	dst[0] = q
	switch layout {
	case frameSet:
		readTickSet(r, dst, 0, len(dst), q, 0)
		return !r.bad
	case frameStride:
		step := unzigzag(r.uvarint())
		if r.bad {
			return false
		}
		s := int64(step)
		for i := 1; i < len(dst); i++ {
			next := q + step
			if (s >= 0 && int64(next) < int64(q)) || (s < 0 && int64(next) > int64(q)) || !validTick(next) {
				return false
			}
			q = next
			dst[i] = q
		}
	case frameUpBits, frameDownBits:
		n := len(dst) - 1
		data := r.take((n + 7) / 8)
		if r.bad || !validBitmap(data, n) {
			r.bad = true
			return false
		}
		step := uint64(1)
		if layout == frameDownBits {
			step = ^uint64(0)
		}
		for i := range n {
			q += step * uint64(data[i/8]>>(i%8)&1)
			if !validTick(q) {
				return false
			}
			dst[i+1] = q
		}
	case framePeriodicUp, framePeriodicDown:
		next, gap := r.count(len(dst)-1), r.count(len(dst)-1)
		if r.bad || next == 0 || gap == 0 || gap > len(dst)-1-next {
			r.bad = true
			return false
		}
		step := uint64(1)
		if layout == framePeriodicDown {
			step = ^uint64(0)
		}
		for i := 1; i < len(dst); i++ {
			if i == next {
				q += step
				if !validTick(q) {
					return false
				}
				next += gap
			}
			dst[i] = q
		}
	case frameDelta8:
		data := r.take(len(dst) - 1)
		if r.bad {
			return false
		}
		for i, delta := range data {
			q += unzigzag(uint64(delta))
			if !validTick(q) {
				return false
			}
			dst[i+1] = q
		}
	case frameOffset8:
		data := r.take(len(dst))
		if r.bad {
			return false
		}
		for i, offset := range data {
			v := q + uint64(offset)
			if !validTick(v) {
				return false
			}
			dst[i] = v
		}
	case frameOffset16:
		data := r.take(2 * len(dst))
		if r.bad {
			return false
		}
		for i := range dst {
			v := q + uint64(binary.LittleEndian.Uint16(data[i*2:]))
			if !validTick(v) {
				return false
			}
			dst[i] = v
		}
	default:
		r.bad = true
		return false
	}
	return true
}

// AppendFrameTickValues 将已校验在 (-2^62, 2^62) 内的整数刻度直接编码为稠密 Float64 QVC\x01 列，
// 跳过 fillFrameTicks 对每个浮点数的反复转换与校验。
func (e *Encoder) AppendFrameTickValues(dst []byte, ticks []uint64, places uint8, options Options) ([]byte, error) {
	tileRows, err := options.tileRows()
	if err != nil || !options.Strategy.usesFrameTicks() || !options.Decimal || options.Places != places || len(ticks) > MaxRows {
		return dst, ErrColumn
	}
	if options.TileRows == 0 && len(ticks) > defaultTileRows && fewSampledChanges(ticks) {
		tileRows = maxTileRows
	}
	scale := math.Pow10(int(places))
	start := len(dst)
	out := appendColumnHeader(dst, Float64, len(ticks), tileRows, nil)
	for first := 0; first < len(ticks); first += tileRows {
		tile := ticks[first:min(first+tileRows, len(ticks))]
		out = e.appendFrameTickTile(out, tile, places, scale)
		if len(out)-start > maxBlockBytes {
			return dst, ErrColumn
		}
	}
	return out, nil
}

func (e *Encoder) appendRawTicks(dst []byte, ticks []uint64, scale float64) []byte {
	e.words = slices.Grow(e.words[:0], len(ticks))[:len(ticks)]
	for i, q := range ticks {
		e.words[i] = math.Float64bits(float64(int64(q)) / scale)
	}
	return appendRaw(dst, e.words, false)
}

func (e *Encoder) appendFrameTickTile(dst []byte, tile []uint64, places byte, scale float64) []byte {
	if len(tile) == 0 {
		return dst
	}
	same := true
	for _, q := range tile[1:] {
		if q != tile[0] {
			same = false
			break
		}
	}
	if same {
		first := int64(tile[0])
		if len(tile) >= 2 && len(tile) <= 16 && first >= math.MinInt16 && first <= math.MaxInt16 {
			out := frameTickHeader(dst, places, frameUpBits, first)
			return append(out, make([]byte, (len(tile)+6)/8)...)
		}
		word := math.Float64bits(float64(first) / scale)
		return binary.LittleEndian.AppendUint64(append(dst, byte(constant)), word)
	}

	first, second := tile[0], tile[1]
	step := second - first
	stride := true
	for i := 2; i < len(tile); i++ {
		if tile[i]-tile[i-1] != step {
			stride = false
			break
		}
	}
	if stride {
		out := frameTickHeader(dst, places, frameStride, int64(first))
		out = binary.AppendVarint(out, int64(step))
		if len(out)-len(dst) >= 1+8*len(tile) {
			return e.appendRawTicks(dst, tile, scale)
		}
		return out
	}

	if sparse, ok := e.appendTickChanges(dst, tile, places, true); ok {
		return sparse
	}
	// Input is already verified. Pack and check steps together, without
	// building a second integer array or converting back to Float64.
	if directByteSteps(step, tile) {
		out := frameTickHeader(dst, places, frameDelta8, int64(first))
		out = slices.Grow(out, len(tile)-1)
		for i, q := range tile[1:] {
			z := zigzag(q - tile[i])
			if z > math.MaxUint8 {
				return e.appendWideTickTile(dst, tile, places, scale)
			}
			out = append(out, byte(z))
		}
		return out
	}
	return e.appendWideTickTile(dst, tile, places, scale)
}

func (e *Encoder) appendWideTickTile(dst []byte, tile []uint64, places byte, scale float64) []byte {
	first, second := tile[0], tile[1]
	a, b := int64(first), int64(second)
	span := frameTickRange{min(a, b), max(a, b), b - a, b - a}
	for i := 2; i < len(tile); i++ {
		q := int64(tile[i])
		s := q - int64(tile[i-1])
		span.minStep, span.maxStep = min(span.minStep, s), max(span.maxStep, s)
		span.low, span.high = min(span.low, q), max(span.high, q)
	}
	switch {
	case span.minStep >= 0 && span.maxStep <= 1:
		return appendFrameSteps(dst, places, frameUpBits, tile)
	case span.minStep >= -1 && span.maxStep <= 0:
		return appendFrameSteps(dst, places, frameDownBits, tile)
	case span.minStep >= math.MinInt8 && span.maxStep <= math.MaxInt8:
		out := frameTickHeader(dst, places, frameDelta8, a)
		out = slices.Grow(out, len(tile)-1)
		for i, q := range tile[1:] {
			out = append(out, byte(zigzag(q-tile[i])))
		}
		return out
	default:
		out := e.appendIrregularTicks(dst, places, span, tile)
		if len(out)-len(dst) >= 1+8*len(tile) {
			return e.appendRawTicks(dst, tile, scale)
		}
		return out
	}
}
