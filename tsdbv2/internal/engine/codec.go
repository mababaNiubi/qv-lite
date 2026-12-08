package engine

import (
	"encoding/binary"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// crc32c checksums a record body. On amd64 it uses the SSE4.2 instruction.
func crc32c(b []byte) uint32 { return disk.CRC32C(b) }

var errCorrupt = disk.ErrCorrupt

// maxRows is the largest row count a block may declare. Real blocks are far
// smaller; the bound only keeps a corrupt length from allocating wildly.
const maxRows = disk.MaxBlockRows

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
