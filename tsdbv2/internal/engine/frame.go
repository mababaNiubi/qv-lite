package engine

import (
	"encoding/binary"
	"math"
)

// Each WAL frame stores one or more complete batches in three columns.
// The worker encodes the series delta, timestamp and value as it appends
// each point.
//
//	payload: base varint | rows uvarint | flags u8 | [scale u8]
//	         | series deltas varint × rows
//	         | [time deltas varint × rows]          unless colTimeSame
//	         | [raw bitmap, 8 bytes per 64 rows]    when both value sections exist
//	         | [scaled values varint × scaled rows] when colScaled
//	         | [raw values, 8 bytes × raw rows]     when colRaw
//
// A value is scaled when it is a multiple of 10^-scale within 53 bits.
// NaN, infinities, values beyond that range and negative zero are stored
// raw, each on its own, so one such value does not make the whole batch
// take eight bytes per value.
const (
	walFrameColumns = 2 // frame type of the columnar layout

	colTimeSame = 1 // every row has the frame's base timestamp
	colScaled   = 2 // a scaled value section follows
	colRaw      = 4 // a raw value section follows
	colFlags    = colTimeSame | colScaled | colRaw

	// maxScaled bounds a scaled value: below it every integer is exact
	// as a float64, so it reads back as the same value.
	maxScaled = 1 << 53
)

// roundValue rounds v to the table's precision, 10^-scale with mul = 10^scale
// and zero for no precision. It returns the rounded value, the integer the
// frame stores it as, and whether it can be one: NaN, infinities, values
// beyond 53 bits and negative zero are kept as they are and stored raw.
func roundValue(v, mul float64) (rounded float64, n int64, scaled bool) {
	if mul == 0 {
		return v, 0, false
	}
	r := math.Round(v * mul)
	if r >= -maxScaled && r < maxScaled {
		rounded = r / mul
		if rounded == 0 && math.Signbit(rounded) {
			return rounded, 0, false
		}
		return rounded, int64(r), true
	}
	// Scaling can overflow or quiet a NaN. The raw column carries the
	// original bits whenever the value exceeds the scaled representation.
	return v, 0, false
}

// frameBuilder reuses its column buffers across frames.
//
// Each column is written at an index into a buffer that is kept at full
// length, and a varint is laid out by hand rather than appended through
// encoding/binary. A row with a changing timestamp and a scaled value can
// take three varints. Each column depends on its previous write position.
// Collecting rows first and encoding each column in its own loop was slower.
type frameBuilder struct {
	sid, time, vals, raw col
	mask                 []uint64
	base                 int64
	rows                 int
	prev                 uint32
}

// col is one column's bytes: b is never shortened, and n is how much of it
// is in use.
type col struct {
	b []byte
	n int
}

// room makes sure k more bytes fit after the ones in use.
func (c *col) room(k int) {
	if c.n+k > len(c.b) {
		c.b = append(c.b, make([]byte, max(k, len(c.b)))...)
	}
}

// varint appends v, zigzag encoded.
func (c *col) varint(v int64) {
	u := uint64(v)<<1 ^ uint64(v>>63)
	c.room(binary.MaxVarintLen64)
	b, i := c.b, c.n
	for u >= 0x80 {
		b[i] = byte(u) | 0x80
		u >>= 7
		i++
	}
	b[i] = byte(u)
	c.n = i + 1
}

// uint64 appends v as eight little-endian bytes.
func (c *col) uint64(v uint64) {
	c.room(8)
	binary.LittleEndian.PutUint64(c.b[c.n:], v)
	c.n += 8
}

func (f *frameBuilder) reset(base int64, rows int) {
	f.sid.n, f.time.n, f.vals.n, f.raw.n = 0, 0, 0, 0
	words := (rows + 63) >> 6
	if cap(f.mask) < words {
		f.mask = make([]uint64, words)
	}
	f.mask = f.mask[:words]
	clear(f.mask)
	f.base, f.rows, f.prev = base, 0, 0
}

// add appends one row. With scaled set, n is the value times 10^scale.
func (f *frameBuilder) add(sid uint32, ts int64, scaled bool, n int64, v float64) {
	f.addCoordinates(sid, ts)
	if scaled {
		f.vals.varint(n)
	} else {
		f.mask[f.rows>>6] |= 1 << (f.rows & 63)
		f.raw.uint64(math.Float64bits(v))
	}
	f.rows++
}

func (f *frameBuilder) addCoordinates(sid uint32, ts int64) {
	f.sid.varint(int64(sid) - int64(f.prev))
	f.prev = sid
	d := ts - f.base
	if f.time.n != 0 || d != 0 {
		// An all-base frame omits this column. On its first change, the
		// preceding deltas become one zero byte each in the existing format.
		if f.time.n == 0 {
			f.time.room(f.rows)
			clear(f.time.b[:f.rows])
			f.time.n = f.rows
		}
		f.time.varint(d)
	}
}

// finish lays the frame out in dst: header, then the payload.
func (f *frameBuilder) finish(dst []byte, seq uint64, scale int) []byte {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, walFrameColumns, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.LittleEndian.PutUint64(dst[start+9:], seq)
	dst = f.appendColumns(dst, scale)
	frame := dst[start:]
	binary.LittleEndian.PutUint32(frame, uint32(len(frame)-8))
	binary.LittleEndian.PutUint32(frame[4:], crc32c(frame[8:]))
	return dst
}

func (f *frameBuilder) appendColumns(dst []byte, scale int) []byte {
	hasScaled, hasRaw := f.vals.n != 0, f.raw.n != 0
	var flags byte
	if f.time.n == 0 {
		flags |= colTimeSame
	}
	if hasScaled {
		flags |= colScaled
	}
	if hasRaw {
		flags |= colRaw
	}
	dst = binary.AppendVarint(dst, f.base)
	dst = binary.AppendUvarint(dst, uint64(f.rows))
	dst = append(dst, flags)
	if hasScaled {
		dst = append(dst, byte(scale))
	}
	dst = append(dst, f.sid.b[:f.sid.n]...)
	dst = append(dst, f.time.b[:f.time.n]...)
	if hasScaled && hasRaw {
		for _, w := range f.mask {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
	}
	dst = append(dst, f.vals.b[:f.vals.n]...)
	dst = append(dst, f.raw.b[:f.raw.n]...)
	return dst
}

// decodeFrameColumns walks a columnar frame and hands its rows to replay
// in the order they were written, so each series gets its rows in arrival
// order. Anything truncated or inconsistent is errCorrupt.
func decodeFrameColumns(b []byte, replay func(sid uint32, ts int64, val float64), s *scratchRows) error {
	base, n := binary.Varint(b)
	if n <= 0 {
		return errCorrupt
	}
	b = b[n:]
	rows, n := binary.Uvarint(b)
	// Every row costs at least one byte, its series delta.
	if n <= 0 || rows == 0 || rows > uint64(len(b)) {
		return errCorrupt
	}
	b = b[n:]
	if len(b) == 0 {
		return errCorrupt
	}
	flags := b[0]
	b = b[1:]
	if flags&^colFlags != 0 || flags&colRaw == 0 && flags&colScaled == 0 {
		return errCorrupt
	}
	p := 1.0
	if flags&colScaled != 0 {
		if len(b) == 0 || b[0] > maxScale {
			return errCorrupt
		}
		p = pow10[b[0]]
		b = b[1:]
	}
	sids := s.sid[:0]
	var prev uint32
	for i := uint64(0); i < rows; i++ {
		d, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		b = b[n:]
		prev = uint32(int64(prev) + d)
		sids = append(sids, prev)
	}
	times := s.TS[:0]
	if flags&colTimeSame != 0 {
		for i := uint64(0); i < rows; i++ {
			times = append(times, base)
		}
	} else {
		for i := uint64(0); i < rows; i++ {
			d, n := binary.Varint(b)
			if n <= 0 {
				return errCorrupt
			}
			b = b[n:]
			times = append(times, base+d)
		}
	}
	// A bitmap says which rows are raw only when both sections exist;
	// with the scaled section alone no row is raw, with the raw section
	// alone every row is.
	var mask []byte
	raw := func(i uint64) bool {
		if flags&colScaled == 0 {
			return true
		}
		return flags&colRaw != 0 && mask[i>>3]&(1<<(i&7)) != 0
	}
	if flags&colScaled != 0 && flags&colRaw != 0 {
		words := (rows + 63) >> 6
		if uint64(len(b)) < words*8 {
			return errCorrupt
		}
		mask, b = b[:words*8], b[words*8:]
	}
	vals := s.val[:0]
	for uint64(len(vals)) < rows {
		vals = append(vals, 0)
	}
	for i := uint64(0); i < rows; i++ {
		if raw(i) {
			continue
		}
		v, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		b = b[n:]
		vals[i] = float64(v) / p
	}
	for i := uint64(0); i < rows; i++ {
		if !raw(i) {
			continue
		}
		if len(b) < 8 {
			return errCorrupt
		}
		vals[i] = math.Float64frombits(binary.LittleEndian.Uint64(b))
		b = b[8:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	s.sid, s.TS, s.val = sids, times, vals
	for i := range vals {
		replay(sids[i], times[i], vals[i])
	}
	return nil
}
