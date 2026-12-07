package main

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

func validModelTimes(times []int64) bool {
	if len(times) == 0 || uint64(times[len(times)-1])-uint64(times[0]) > 1<<50 {
		return false
	}
	for i := 1; i < len(times); i++ {
		if times[i] < times[i-1] {
			return false
		}
	}
	return true
}

func appendModelValues(dst []byte, values []uint64, planes bool) []byte {
	var used uint64
	for i, v := range values {
		values[i] = tsdb.ZigZagEncode(int64(v))
		used |= values[i]
	}
	width := (bits.Len64(used) + 7) / 8
	dst = append(dst, byte(width))
	if planes && width > 1 {
		return appendBytePlanes(dst, values, width)
	}
	for _, value := range values {
		dst = appendFrontTailWord(dst, value, width)
	}
	return dst
}

func readModelValues(r *byteReader, values []uint64, planes bool) {
	width := int(r.octet())
	if width > 8 {
		r.err = errBlock
		return
	}
	b := r.take(len(values) * width)
	if r.err != nil {
		return
	}
	for i := range values {
		var v uint64
		if planes && width > 1 {
			for j := 0; j < width; j++ {
				v |= uint64(b[j*len(values)+i]) << (8 * j)
			}
		} else {
			v = readFrontTailWord(b[i*width : (i+1)*width])
		}
		values[i] = uint64(tsdb.ZigZagDecode(v))
	}
}

func newModelProbeCodec(name string, kind columnType, mode modelMode, planes bool) floatProbeCodec {
	return newModelLayoutProbeCodec(name, kind, mode, planes, false)
}

func newModelLayoutProbeCodec(name string, kind columnType, mode modelMode, planes, grouped bool) floatProbeCodec {
	var dst, patch, controls []byte
	var ticks, work, bands []uint64
	var result column
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		if len(f.times) != f.rows() || !validModelTimes(f.times) || f.valid != nil {
			return nil, errBlock
		}
		dst, patch, controls = dst[:0], patch[:0], controls[:0]
		ticks = grow(ticks, f.rows())
		lastPatch, repairs := -1, 0
		for i, word := range f.words {
			value, repair, ok := word, uint64(0), true
			if kind == floatColumn {
				value, repair, ok = nearestLayeredTick(word, modelScale)
			}
			if !ok || modelMagnitude(int64(value)) >= modelLimit {
				dst = append(dst, 0)
				for _, w := range f.words {
					dst = binary.LittleEndian.AppendUint64(dst, w)
				}
				return dst, nil
			}
			ticks[i] = value
			if repair != 0 {
				patch = binary.AppendUvarint(patch, uint64(i-lastPatch))
				patch = binary.AppendUvarint(patch, repair)
				lastPatch, repairs = i, repairs+1
			}
		}
		layout := byte(1)
		if planes {
			layout = 2
		}
		if grouped {
			layout += 2
		}
		dst = append(dst, layout)
		dst = binary.AppendUvarint(dst, uint64(repairs))
		controlLength := len(dst)
		if grouped {
			dst = binary.LittleEndian.AppendUint32(dst, 0)
		}
		for start := 0; start < f.rows(); start += modelTile {
			end := min(start+modelTile, f.rows())
			q, ts := ticks[start:end], f.times[start:end]
			p := fitModel(ts, q, mode)
			if grouped {
				controls = appendModelParameters(controls, p)
			} else {
				dst = appendModelParameters(dst, p)
			}
			work = grow(work, len(q))
			prev := int64(0)
			for i, v := range q {
				if p.mode == modelDelta {
					work[i] = v - uint64(prev)
					prev = int64(v)
				} else {
					r := int64(v) - p.at(ts, i)
					work[i] = uint64(r - prev*p.weight/4)
					prev = r
				}
			}
			if p.mode == modelLift || p.mode == modelClockLift {
				bands = grow(bands, len(q))
				modelLiftForward(bands, work)
				m := (len(q) + 1) / 2
				dst = binary.AppendVarint(dst, int64(bands[0]))
				dst = appendModelValues(dst, bands[1:m], planes)
				dst = appendModelValues(dst, bands[m:], planes)
			} else if p.mode == modelDelta {
				// A large first reading should not widen every small delta.
				dst = binary.AppendVarint(dst, int64(work[0]))
				dst = appendModelValues(dst, work[1:], planes)
			} else {
				dst = appendModelValues(dst, work, planes)
			}
		}
		dst = append(dst, patch...)
		if grouped {
			binary.LittleEndian.PutUint32(dst[controlLength:], uint32(len(controls)))
			firstValue, end := controlLength+4, len(dst)
			dst = append(dst, controls...)
			copy(dst[firstValue+len(controls):], dst[firstValue:end])
			copy(dst[firstValue:], controls)
		}
		return dst, nil
	}, decodeTimed: func(b []byte, times []int64) (column, error) {
		if len(times) > maxRows || !validModelTimes(times) {
			return column{}, errBlock
		}
		r := byteReader{b: b}
		layout := r.octet()
		if layout > 4 || r.err != nil {
			return column{}, errBlock
		}
		result.kind = kind
		result = result.resize(len(times))
		if layout == 0 {
			for i := range times {
				result.words[i] = r.word()
			}
		} else {
			count := r.uvarint()
			if count > uint64(len(times)) || (kind != floatColumn && count != 0) {
				return column{}, errBlock
			}
			control := &r
			if layout > 2 {
				b := r.take(4)
				if r.err != nil {
					return column{}, r.err
				}
				n := int(binary.LittleEndian.Uint32(b))
				if n < 1 || n > len(r.b) {
					return column{}, errBlock
				}
				control = &byteReader{b: r.take(n)}
			}
			for start := 0; start < len(times); start += modelTile {
				end := min(start+modelTile, len(times))
				values, ts := result.words[start:end], times[start:end]
				p := readModelParameters(control, ts)
				if control.err != nil {
					return column{}, control.err
				}
				if p.mode == modelLift || p.mode == modelClockLift {
					bands = grow(bands, len(values))
					m := (len(values) + 1) / 2
					bands[0] = uint64(readModelVarint(&r))
					readModelValues(&r, bands[1:m], layout&1 == 0)
					readModelValues(&r, bands[m:], layout&1 == 0)
					modelLiftInverse(values, bands)
				} else if p.mode == modelDelta {
					values[0] = uint64(readModelVarint(&r))
					readModelValues(&r, values[1:], layout&1 == 0)
				} else {
					readModelValues(&r, values, layout&1 == 0)
				}
				if r.err != nil {
					return column{}, r.err
				}
				prev := int64(0)
				for i, v := range values {
					if p.mode == modelDelta {
						prev += int64(v)
						values[i] = uint64(prev)
					} else {
						prev = int64(v) + prev*p.weight/4
						values[i] = uint64(prev + p.at(ts, i))
					}
					if modelMagnitude(int64(values[i])) >= modelLimit {
						return column{}, errBlock
					}
					if kind == floatColumn {
						values[i] = math.Float64bits(float64(int64(values[i])) / modelScale)
					}
				}
			}
			last := -1
			for range count {
				gap, change := r.uvarint(), r.uvarint()
				if gap == 0 || gap > uint64(len(times)-1-last) || change == 0 {
					return column{}, errBlock
				}
				last += int(gap)
				result.words[last] ^= change
			}
			if control != &r && len(control.b) != 0 {
				return column{}, errBlock
			}
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return result, nil
	}}
}
