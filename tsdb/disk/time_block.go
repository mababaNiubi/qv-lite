package disk

import (
	"encoding/binary"
	"math"
	"slices"
	"sort"
)

const MaxBlockRows = 1 << 32

// 时间块编码标记：一个块保存单个 run 的全部时间戳。
// 首时间戳相对于组基准 base 存储，使同一采集周期内的多个 run 只需 1 字节。
const (
	timeDeltas = 0 // rows uvarint | first varint | 后续逐行差值 varint
	timeRLE    = 1 // rows uvarint | first varint | 恒定步长 delta varint
	timeSingle = 2 // 仅 1 行：first varint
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
	if flag == timeRLE {
		first, step, rest, err := readRegular(src, base, rows)
		if err != nil {
			return dst, src, err
		}
		return appendRegular(dst, first, step, rows), rest, nil
	}
	if flag != timeDeltas {
		return dst, src, ErrCorrupt
	}
	n, kn := binary.Uvarint(src)
	if kn <= 0 || n == 0 || n > MaxBlockRows || n != uint64(rows) || n > uint64(len(src)) {
		return dst, src, ErrCorrupt
	}
	src = src[kn:]
	first, k := binary.Varint(src)
	if k <= 0 {
		return dst, src, ErrCorrupt
	}
	src = src[k:]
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

func readRegular(src []byte, base int64, rows int) (first, step int64, rest []byte, err error) {
	n, k := binary.Uvarint(src)
	if k <= 0 || n < 2 || n > MaxBlockRows || n != uint64(rows) {
		return 0, 0, nil, ErrCorrupt
	}
	src = src[k:]
	first, k = binary.Varint(src)
	if k <= 0 {
		return 0, 0, nil, ErrCorrupt
	}
	src = src[k:]
	step, k = binary.Varint(src)
	if k <= 0 {
		return 0, 0, nil, ErrCorrupt
	}
	return base + first, step, src[k:], nil
}

func appendRegular(dst []int64, first, step int64, n int) []int64 {
	dst = slices.Grow(dst, n)
	for range n {
		dst = append(dst, first)
		first += step
	}
	return dst
}

// StrictTimes checks a committed run after duplicate resolution.
func StrictTimes(ts []int64) bool {
	for i := 1; i < len(ts); i++ {
		if ts[i] <= ts[i-1] {
			return false
		}
	}
	return true
}

// RunOrder checks full run boundaries even for empty and latest-only windows.
// Reset between series. The standalone time codec also supports duplicate times.
type RunOrder struct {
	last int64
	have bool
}

func (o *RunOrder) accept(first, last int64) bool {
	if o.have && first <= o.last {
		return false
	}
	o.last, o.have = last, true
	return true
}

// DecodeTimeWindow returns the original row offset and ordered timestamps
// in the inclusive interval. The caller has bounded rows by the group limit.
func DecodeTimeWindow(src []byte, base int64, rows int, dst []int64, start, end int64, lastOnly bool) (int, []int64, error) {
	return (*RunOrder)(nil).DecodeWindow(src, base, rows, dst, start, end, lastOnly)
}

func (o *RunOrder) DecodeWindow(src []byte, base int64, rows int, dst []int64, start, end int64, lastOnly bool) (int, []int64, error) {
	if len(src) > 0 && src[0] == timeRLE {
		first, step, rest, err := readRegular(src[1:], base, rows)
		// Unsigned distance handles a sorted interval crossing zero, including
		// a two-point difference that exceeds MaxInt64.
		if err != nil || len(rest) != 0 || uint64(step) > (uint64(math.MaxInt64)-uint64(first))/uint64(rows-1) {
			return 0, nil, ErrCorrupt
		}
		last := first + int64(rows-1)*step
		if o != nil && (step == 0 || !o.accept(first, last)) {
			return 0, nil, ErrCorrupt
		}
		if start > end || last < start || first > end {
			return 0, dst[:0], nil
		}
		lo, hi := 0, rows
		if end < last {
			hi = 1 + int((uint64(end)-uint64(first))/uint64(step))
		}
		if start > first {
			lo = 1 + int((uint64(start)-uint64(first)-1)/uint64(step))
		}
		if lastOnly && hi > lo {
			lo = hi - 1
		}
		return lo, appendRegular(dst[:0], first+int64(lo)*step, step, hi-lo), nil
	}
	ts, rest, err := DecodeTimeBlock(src, base, rows, dst[:0])
	if err != nil || len(rest) != 0 || len(ts) != rows || rows < 1 || o == nil && !slices.IsSorted(ts) || o != nil && (!StrictTimes(ts) || !o.accept(ts[0], ts[rows-1])) {
		return 0, nil, ErrCorrupt
	}
	if start > end || ts[0] > end || ts[rows-1] < start {
		return 0, ts[:0], nil
	}
	lo, hi := 0, rows
	if ts[0] < start {
		lo = sort.Search(rows, func(i int) bool { return ts[i] >= start })
	}
	if ts[rows-1] > end {
		hi = sort.Search(rows, func(i int) bool { return ts[i] > end })
	}
	if lastOnly && hi > lo {
		lo = hi - 1
	}
	// The returned view can start inside the caller’s workspace.
	return lo, ts[lo:hi], nil
}
