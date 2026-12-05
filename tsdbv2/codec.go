package tsdbv2

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// crc32c checksums a record body. On amd64 it uses the SSE4.2 instruction.
func crc32c(b []byte) uint32 { return crc32.Checksum(b, crc32cTable) }

var errCorrupt = errors.New("tsdbv2: corrupt or truncated data")

// maxRows is the largest row count a block may declare. Real blocks are far
// smaller; the bound only keeps a corrupt length from allocating wildly.
const maxRows = 1 << 32

// Time-block flags. A block holds the timestamps of one run. The first
// timestamp is stored relative to a base, so runs from the same collection
// cycle cost one byte each.
const (
	timeDeltas = 0 // rows, first, then one signed delta per further row
	timeRLE    = 1 // rows, first, one constant delta
	timeSingle = 2 // first
)

func appendTimeBlock(dst []byte, ts []int64, base int64) []byte {
	n := len(ts)
	if n == 1 {
		dst = append(dst, timeSingle)
		return binary.AppendVarint(dst, ts[0]-base)
	}
	d := ts[1] - ts[0]
	rle := true
	for i := 2; i < n; i++ {
		if ts[i]-ts[i-1] != d {
			rle = false
			break
		}
	}
	if rle {
		dst = append(dst, timeRLE)
		dst = binary.AppendUvarint(dst, uint64(n))
		dst = binary.AppendVarint(dst, ts[0]-base)
		return binary.AppendVarint(dst, d)
	}
	dst = append(dst, timeDeltas)
	dst = binary.AppendUvarint(dst, uint64(n))
	dst = binary.AppendVarint(dst, ts[0]-base)
	prev := ts[0]
	for _, t := range ts[1:] {
		dst = binary.AppendVarint(dst, t-prev)
		prev = t
	}
	return dst
}

func decodeTimeBlock(src []byte, base int64, rows int, dst []int64) ([]int64, []byte, error) {
	if len(src) == 0 {
		return dst, src, errCorrupt
	}
	flag := src[0]
	src = src[1:]
	if flag == timeSingle {
		if rows != 1 {
			return dst, src, errCorrupt
		}
		first, k := binary.Varint(src)
		if k <= 0 {
			return dst, src, errCorrupt
		}
		return append(dst, first+base), src[k:], nil
	}
	if flag != timeRLE && flag != timeDeltas {
		return dst, src, errCorrupt
	}
	n, kn := binary.Uvarint(src)
	// Every row after the first costs at least one byte in the delta form.
	if kn <= 0 || n == 0 || n > maxRows || n != uint64(rows) || (flag == timeDeltas && n > uint64(len(src))) {
		return dst, src, errCorrupt
	}
	src = src[kn:]
	first, k := binary.Varint(src)
	if k <= 0 {
		return dst, src, errCorrupt
	}
	src = src[k:]
	if flag == timeRLE {
		d, kd := binary.Varint(src)
		if kd <= 0 || n < 2 {
			return dst, src, errCorrupt
		}
		src = src[kd:]
		t := first + base
		for i := uint64(0); i < n; i++ {
			dst = append(dst, t)
			if i+1 < n {
				t += d
			}
		}
		return dst, src, nil
	}
	prev := first
	dst = append(dst, first+base)
	for i := uint64(1); i < n; i++ {
		d, kd := binary.Varint(src)
		if kd <= 0 {
			return dst, src, errCorrupt
		}
		src = src[kd:]
		prev += d
		dst = append(dst, prev+base)
	}
	return dst, src, nil
}

// Float-block codec ids. The codec is recorded per value block, so a new
// encoder is a new id and never a format change.
const (
	floatRaw    = 0 // little-endian IEEE bits, 8 bytes per value
	floatScaled = 1 // multiples of 10^-scale: first value then deltas
)

const (
	floatFormDeltas = 0
	floatFormRLE    = 1 // one constant delta (0 when there is a single value)
	maxScale        = 7
)

var pow10 = [8]float64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7}

// decimalScale returns the smallest k for which every value is an exact
// multiple of 10^-k and small enough to scale into an int64. A scale that
// does not fit is abandoned at its first unsuitable value, so the search
// costs about one rounding per value however many scales it tries.
// Negative zero is not scalable: as an integer it would read back as
// positive zero.
func decimalScale(val []float64) (int, bool) {
	for k := 0; k <= maxScale; k++ {
		p := pow10[k]
		ok := true
		for _, v := range val {
			s := math.Round(v * p)
			if math.Abs(s) >= 1<<53 || s/p != v || (s == 0 && math.Signbit(v)) {
				ok = false
				break
			}
		}
		if ok {
			return k, true
		}
	}
	return 0, false
}

func appendFloatBlock(dst []byte, val []float64) []byte {
	k, ok := decimalScale(val)
	if !ok {
		dst = append(dst, floatRaw)
		for _, v := range val {
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
		}
		return dst
	}
	p := pow10[k]
	n := len(val)
	s0 := int64(math.Round(val[0] * p))
	d := int64(0)
	rle := true
	if n >= 2 {
		d = int64(math.Round(val[1]*p)) - s0
		for i := 2; i < n; i++ {
			if int64(math.Round(val[i]*p))-int64(math.Round(val[i-1]*p)) != d {
				rle = false
				break
			}
		}
	}
	dst = append(dst, floatScaled, byte(k), floatFormDeltas)
	if rle {
		dst[len(dst)-1] = floatFormRLE
	}
	dst = binary.AppendVarint(dst, s0)
	if rle {
		return binary.AppendVarint(dst, d)
	}
	prev := s0
	for i := 1; i < n; i++ {
		s := int64(math.Round(val[i] * p))
		dst = binary.AppendVarint(dst, s-prev)
		prev = s
	}
	return dst
}

func decodeFloatBlock(src []byte, n int, dst []float64) ([]float64, []byte, error) {
	if len(src) == 0 || n <= 0 || n > maxRows {
		return dst, src, errCorrupt
	}
	switch src[0] {
	case floatRaw:
		src = src[1:]
		if n > len(src)/8 {
			return dst, src, errCorrupt
		}
		for i := 0; i < n; i++ {
			dst = append(dst, math.Float64frombits(binary.LittleEndian.Uint64(src[8*i:])))
		}
		return dst, src[8*n:], nil
	case floatScaled:
		if len(src) < 4 || src[1] > maxScale {
			return dst, src, errCorrupt
		}
		p := pow10[src[1]]
		form := src[2]
		src = src[3:]
		first, kn := binary.Varint(src)
		if kn <= 0 {
			return dst, src, errCorrupt
		}
		src = src[kn:]
		s := first
		switch form {
		case floatFormRLE:
			d, kd := binary.Varint(src)
			if kd <= 0 {
				return dst, src, errCorrupt
			}
			src = src[kd:]
			for i := 0; i < n; i++ {
				dst = append(dst, float64(s)/p)
				s += d
			}
		case floatFormDeltas:
			dst = append(dst, float64(s)/p)
			for i := 1; i < n; i++ {
				d, kd := binary.Varint(src)
				if kd <= 0 {
					return dst, src, errCorrupt
				}
				src = src[kd:]
				s += d
				dst = append(dst, float64(s)/p)
			}
		default:
			return dst, src, errCorrupt
		}
		return dst, src, nil
	}
	return dst, src, errCorrupt
}
