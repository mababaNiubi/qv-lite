package columncodec

import (
	"encoding/binary"
	"math"
)

func (e *Encoder) appendWords(dst []byte, kind Kind, v []uint64, o Options) []byte {
	if len(v) == 0 {
		return dst
	}
	if o.Strategy == Raw || o.Strategy == BytePlanes {
		return appendRaw(dst, v, o.Strategy == BytePlanes)
	}
	same := true
	for _, value := range v[1:] {
		if value != v[0] {
			same = false
			break
		}
	}
	if same {
		if kind == Float64 && o.Strategy.usesFrameTicks() {
			if out, ok := appendShortFrameConstant(dst, v[0], len(v), o); ok {
				return out
			}
		}
		if kind == Int64 && (o.Strategy == Auto || o.Strategy == CounterExceptions) && varintSize(zigzag(v[0])) < 7 {
			return binary.AppendUvarint(append(dst, byte(smallSteps), 0), zigzag(v[0]))
		}
		return binary.LittleEndian.AppendUint64(append(dst, byte(constant)), v[0])
	}
	if kind == Int64 && (o.Strategy == Auto || o.Strategy == CounterExceptions) {
		data, ok := appendSmallSteps(dst, v)
		if ok {
			return data
		}
		dst = data
		if o.Strategy == CounterExceptions {
			if data, ok = appendSmallStepExceptions(dst, v); ok {
				return data
			}
		}
	}
	if kind == Bool {
		return appendBoolStates(dst, v)
	}
	if kind == Int64 {
		if coded, ok := wordStates(dst, v); ok {
			return coded
		}
		base := minimum(v)
		p := samplePredictor(v, base)
		coded := e.appendPrediction(append(dst, byte(numeric)), v, p, base, 0, allowSimple8b|allowPlanes)
		return keepOrRaw(dst, coded, v)
	}
	return e.appendFloats(dst, v, o)
}

func appendRaw(dst []byte, values []uint64, planes bool) []byte {
	tag := rawWords
	if planes {
		tag = wordPlanes
	}
	return appendWordsWidth(append(dst, byte(tag)), values, 8, planes)
}

func keepOrRaw(start, coded []byte, values []uint64) []byte {
	if len(coded)-len(start) >= 1+len(values)*8 {
		return appendRaw(coded[:len(start)], values, false)
	}
	return coded
}

func minimum(v []uint64) uint64 {
	base := v[0]
	for _, value := range v[1:] {
		base = min(base, value)
	}
	return base
}

func readWords(r *reader, kind Kind, dst []uint64, complete bool) {
	tag := mode(r.byte())
	switch tag {
	case rawWords, wordPlanes:
		readWordsWidth(r, dst, 8, tag == wordPlanes)
	case constant:
		word := r.word()
		for i := range dst {
			dst[i] = word
		}
	case stateIDs, stateRuns:
		if kind != Int64 && kind != Bool {
			r.bad = true
			return
		}
		readWordStates(r, dst, tag)
	case boolBits:
		if kind != Bool {
			r.bad = true
			return
		}
		bitmap := r.take((len(dst) + 7) / 8)
		if r.bad || !validBitmap(bitmap, len(dst)) {
			r.bad = true
			return
		}
		for i := range dst {
			dst[i] = uint64(bitmap[i/8]>>(i%8)) & 1
		}
	case numeric:
		if kind != Int64 {
			r.bad = true
			return
		}
		readPrediction(r, dst, arithmeticMask)
	case smallSteps:
		if kind != Int64 {
			r.bad = true
			return
		}
		readSmallSteps(r, dst)
	case smallStepExceptions:
		if kind != Int64 {
			r.bad = true
			return
		}
		readSmallStepExceptions(r, dst)
	case tickChanges:
		if kind != Float64 {
			r.bad = true
			return
		}
		readTickChanges(r, dst)
	case floatBinary32:
		if kind != Float64 {
			r.bad = true
			return
		}
		readBinary32(r, dst)
	case binary32Rows, binary32RawSplit:
		if kind != Float64 {
			r.bad = true
			return
		}
		readRawBinary32(r, dst, tag)
	case binary32NarrowRows:
		if kind != Float64 {
			r.bad = true
			return
		}
		readNarrowBinary32(r, dst)
	case binary32PrefixRows:
		if kind != Float64 {
			r.bad = true
			return
		}
		readPrefixBinary32(r, dst)
	case binary32Decimal:
		if kind != Float64 {
			r.bad = true
			return
		}
		readBinary32Decimal(r, dst)
	case tickRepairs:
		if kind != Float64 {
			r.bad = true
			return
		}
		readTickRepairs(r, dst)
	case floatDictionary:
		if kind != Float64 {
			r.bad = true
			return
		}
		readFloatDictionary(r, dst)
	case frameTicks:
		if kind != Float64 {
			r.bad = true
			return
		}
		readFrameTicks(r, dst)
	case ticks, floatTail, periodXOR, impulse:
		if kind != Float64 {
			r.bad = true
			return
		}
		readFloats(r, dst, tag, complete)
	default:
		r.bad = true
	}
	if kind == Bool {
		for _, word := range dst {
			if word > 1 {
				r.bad = true
				return
			}
		}
	}
}

const arithmeticMask = 1<<firstDifference | 1<<secondDifference | 1<<blockOffset

type patch struct {
	row   int
	value uint64
}

func appendPatches(dst []byte, patches []patch) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(patches)))
	last := -1
	for _, p := range patches {
		dst = binary.AppendUvarint(dst, uint64(p.row-last))
		dst = binary.AppendUvarint(dst, p.value)
		last = p.row
	}
	return dst
}

func readPatches(r *reader, rows int, apply func(int, uint64) bool) {
	n, last := r.count(rows), -1
	for range n {
		gap, value := r.count(rows-1-last), r.uvarint()
		if r.bad || gap == 0 || !apply(last+gap, value) {
			r.bad = true
			return
		}
		last += gap
	}
}

func ordered(word uint64) uint64 {
	return word ^ (uint64(int64(word)>>63) | 1<<63)
}

func unordered(word uint64) uint64 {
	return word ^ (uint64(int64(^word)>>63) | 1<<63)
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
