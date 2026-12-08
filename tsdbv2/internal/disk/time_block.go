package disk

import (
	"encoding/binary"
)

const MaxBlockRows = 1 << 32

// Time-block flags. A block holds the timestamps of one run. The first
// timestamp is stored relative to a base, so runs from the same collection
// cycle cost one byte each.
const (
	timeDeltas = 0 // rows, first, then one signed delta per further row
	timeRLE    = 1 // rows, first, one constant delta
	timeSingle = 2 // first
)

func AppendTimeBlock(dst []byte, ts []int64, base int64) []byte {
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

func DecodeTimeBlock(src []byte, base int64, rows int, dst []int64) ([]int64, []byte, error) {
	if len(src) == 0 {
		return dst, src, ErrCorrupt
	}
	flag := src[0]
	src = src[1:]
	if flag == timeSingle {
		if rows != 1 {
			return dst, src, ErrCorrupt
		}
		first, k := binary.Varint(src)
		if k <= 0 {
			return dst, src, ErrCorrupt
		}
		return append(dst, first+base), src[k:], nil
	}
	if flag != timeRLE && flag != timeDeltas {
		return dst, src, ErrCorrupt
	}
	n, kn := binary.Uvarint(src)
	// Every row after the first costs at least one byte in the delta form.
	if kn <= 0 || n == 0 || n > MaxBlockRows || n != uint64(rows) || (flag == timeDeltas && n > uint64(len(src))) {
		return dst, src, ErrCorrupt
	}
	src = src[kn:]
	first, k := binary.Varint(src)
	if k <= 0 {
		return dst, src, ErrCorrupt
	}
	src = src[k:]
	if flag == timeRLE {
		d, kd := binary.Varint(src)
		if kd <= 0 || n < 2 {
			return dst, src, ErrCorrupt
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
			return dst, src, ErrCorrupt
		}
		src = src[kd:]
		prev += d
		dst = append(dst, prev+base)
	}
	return dst, src, nil
}

// Float-block codec ids. The codec is recorded per value block, so a new
// encoder is a new id and never a format change.
