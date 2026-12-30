package columncodec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

// Offsets are unsigned relative to the minimum verified tick. A residue
// bitmap can replace each incomplete hundred by its ordered set of members.
// Restrict this layout to 32-bit offsets; wider spans retain the old codec.
const frameSet byte = 8
const setRank byte = 64

type tickPlan struct {
	width      int
	exceptions int
	bytes      int
	ranked     bool
}

// tail[w] counts offsets requiring more than w bits. Every exception
// costs a uint16 row plus one uvarint byte per seven remaining bits.
func (p *tickPlan) consider(hist [33]int, n, header int, ranked bool) {
	var tail [33]int
	for i := 31; i >= 0; i-- {
		tail[i] = tail[i+1] + hist[i+1]
	}

	for w := 1; w <= 32; w++ {
		size := header + (n*w+7)/8 + 3*tail[w]
		for j := w + 7; j < 32; j += 7 {
			size += tail[j]
		}
		if size < p.bytes {
			*p = tickPlan{w, tail[w], size, ranked}
		}
		if tail[w] == 0 {
			break
		}
	}
}

// A Simple8b word holds at most this many values of each bit length.
// Charge in 1/240 words, rounding down. Runs of ones have their own
// selector. No valid word can be charged more than 240 units.
var tickUnits = [34]int{
	4, 1, 8, 12, 16, 20, 24, 30, 34, 40, 40, 48, 48, 60, 60, 60,
	80, 80, 80, 80, 80, 120, 120, 120, 120, 120, 120, 120, 120, 120, 120, 240, 240, 240,
}

// A byte-plane exception stores at least as many bytes as the unpatched
// integer. The packed alternative needs whole words. Ignore all headers
// except the mode, scale, predictor, seed, residual mode and patch count.
type tickFloor struct{ units, bytes int }

func (f *tickFloor) add(delta uint64) {
	w := bits.Len64(zigzag(delta))
	f.units += tickUnits[w]
	f.bytes += (w + 7) / 8
}
func (f tickFloor) size() int { return 13 + min(f.bytes, 8*((f.units+239)/240)) }

func (e *Encoder) appendIrregularTicks(dst []byte, places byte, span frameTickRange, v []uint64) []byte {
	start := len(dst)
	offsets := span.high-span.low <= math.MaxUint16
	eligible := len(v) >= 32 && span.high-span.low <= math.MaxUint32 && span.low <= tickBound-1-math.MaxUint32*100
	var plan tickPlan
	if offsets {
		if !eligible {
			return appendFrameOffsets(dst, places, span, v)
		}
		// Offset payloads have an exact cost without materializing them.
		width, _, q := offsetLayout(span)
		plan.bytes = 3 + varintSize(zigzag(uint64(q))) + width*len(v)
	} else {
		e.patches = e.patches[:0]
		if !eligible {
			return e.appendTickPrediction(dst, v, places, 0, false)
		}
		plan.bytes = math.MaxInt
	}
	base := uint64(span.low)
	var mask [13]byte
	var hist [33]int
	var floor tickFloor
	prev := v[0]
	for i, q := range v {
		if !offsets && i != 0 {
			floor.add(q - prev)
			prev = q
		}
		x := uint32(q - base)
		hist[bits.Len32(x)]++
		r := x % 100
		mask[r/8] |= 1 << (r % 8)
	}
	var head [16]byte
	header := len(frameTickHeader(head[:0], places, frameSet, span.low)) + 3

	plan.consider(hist, len(v), header, false)
	var rank [100]uint32
	var k uint32
	for _, b := range mask {
		k += uint32(bits.OnesCount8(b))
	}
	// Skip dense sets when even a generous estimate of the fractional
	// bit saving cannot amortize the bitmap. Actual costs decide below.
	if k < 100 && int(100-k)*len(v)*2 > len(mask)*8*int(k) {
		var next uint32
		for i, b := range mask {
			for b != 0 {
				rank[8*i+bits.TrailingZeros8(b)] = next
				next++
				b &= b - 1
			}
		}
		clear(hist[:])
		for _, q := range v {
			x := uint32(q - base)
			hist[bits.Len32(x/100*k+rank[x%100])]++
		}
		plan.consider(hist, len(v), header+len(mask), true)
	}
	if offsets {
		if plan.width == 0 {
			return appendFrameOffsets(dst, places, span, v)
		}
	} else if span.minStep == span.maxStep || plan.bytes >= floor.size() {
		// An inconclusive bound must not change tie breaking.
		dst = e.appendTickPrediction(dst, v, places, 0, false)
		if len(dst)-start <= plan.bytes {
			return dst
		}
	}
	dst = frameTickHeader(slices.Grow(dst[:start], plan.bytes), places, frameSet, span.low)
	flag := byte(plan.width)
	if plan.ranked {
		flag |= setRank
	}
	dst = binary.LittleEndian.AppendUint16(append(dst, flag), uint16(plan.exceptions))
	if plan.ranked {
		dst = append(dst, mask[:]...)
	}
	w := uint(plan.width)
	n := (len(v)*plan.width + 7) / 8
	data := dst[len(dst) : len(dst)+n]
	dst = dst[:len(dst)+n]
	var acc uint64
	var used uint
	j := 0
	for i, q := range v {
		x := uint32(q - base)
		if plan.ranked {
			x = x/100*k + rank[x%100]
		}
		if high := x >> w; high != 0 {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(i))
			dst = binary.AppendUvarint(dst, uint64(high))
			x -= high << w
		}
		acc |= uint64(x) << used
		used += w
		if used >= 32 {
			binary.LittleEndian.PutUint32(data[j:], uint32(acc))
			j += 4
			used -= 32
			acc >>= 32
		}
	}
	for ; j < n; j++ {
		data[j] = byte(acc)
		acc >>= 8
	}
	return dst
}

// Read only requested low bits. Validate every exception, even outside
// the requested interval. A zero scale returns integer ticks for merging.
func readTickSet(r *reader, dst []uint64, lo, hi int, base uint64, scale float64) {
	flag := r.byte()
	w := int(flag &^ setRank)
	count := r.take(2)
	if r.bad || w < 1 || w > 32 || !validTick(base) || int64(base) > tickBound-1-math.MaxUint32*100 {
		r.bad = true
		return
	}
	n := int(binary.LittleEndian.Uint16(count))
	if n > len(dst) {
		r.bad = true
		return
	}
	var residues [100]byte
	var k uint64
	if flag&setRank != 0 {
		mask := r.take(13)
		if r.bad || mask[12] > 15 {
			r.bad = true
			return
		}
		for i, b := range mask {
			for b != 0 {
				residues[k] = byte(8*i + bits.TrailingZeros8(b))
				k++
				b &= b - 1
			}
		}
		if k == 0 {
			r.bad = true
			return
		}
	}
	size := len(dst) * w
	data := r.take((size + 7) / 8)
	if r.bad || !validBitmap(data, size) {
		r.bad = true
		return
	}
	// A value occupies at most five adjacent bytes, even unaligned.
	lowMask := uint64(1)<<w - 1
	// For unranked rows without exceptions no intermediate tick array
	// is needed. The integer merge path never performs a float conversion.
	if n == 0 && k == 0 && scale != 0 {
		for i := lo; i < hi; i++ {
			x := packedOffset(data, i*w, lowMask)
			dst[i] = math.Float64bits(float64(int64(base+x)) / scale)
		}
		return
	}
	for i := lo; i < hi; i++ {
		dst[i] = packedOffset(data, i*w, lowMask)
	}
	prev := -1

	for range n {
		pos := r.take(2)
		if r.bad {
			return
		}
		i := int(binary.LittleEndian.Uint16(pos))
		high := r.uvarint()
		if r.bad || i <= prev || i >= len(dst) || high == 0 || high > math.MaxUint32>>w {
			r.bad = true
			return
		}
		prev = i
		if i >= lo && i < hi {
			dst[i] |= high << w
		}
	}
	// For x < 2^32 and k <= 100 rounding 2^40/k upwards adds
	// less than 1/256 to x/k, too little to cross a quotient boundary.
	var inverse uint64
	if k != 0 {
		inverse = ((1 << 40) + k - 1) / k
	}
	for i := lo; i < hi; i++ {
		x := dst[i]
		if k != 0 {
			hi, low := bits.Mul64(x, inverse)
			group := hi<<24 | low>>40
			x = group*100 + uint64(residues[x-group*k])
		}
		x += base
		if scale != 0 {
			x = math.Float64bits(float64(int64(x)) / scale)
		}
		dst[i] = x
	}
}

func packedOffset(data []byte, pos int, lowMask uint64) uint64 {
	b := data[pos/8:]
	var x uint64
	if len(b) >= 8 {
		x = binary.LittleEndian.Uint64(b)
	} else {
		for j := len(b) - 1; j >= 0; j-- {
			x = x<<8 | uint64(b[j])
		}
	}
	return (x >> uint(pos%8)) & lowMask
}
