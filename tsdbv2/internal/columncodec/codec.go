// Package columncodec encodes the values of one time-ordered column.
// Encoder writes a QVC payload and Decode restores its values and validity bits.
package columncodec

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// MaxRows bounds allocations when decoding an untrusted payload.
const MaxRows = 65536

const (
	defaultTileRows = 512
	maxTileRows     = 4096
	maxBlockBytes   = 64 << 20
	magic           = "QVC\x01"
)

var (
	ErrColumn = errors.New("columncodec: invalid column or options")
	ErrFormat = errors.New("columncodec: invalid version or payload")
)

// Kind specifies how to interpret each value.
type Kind byte

const (
	Float64 Kind = iota + 1
	Int64
	Bool
	String
)

// Column contains either Words or Text. Float64 words contain math.Float64bits,
// Int64 words contain uint64(int64Value), and Bool words contain 0 or 1.
// A nil Valid bitmap means every row is present. Set bits mark present rows.
type Column struct {
	Kind  Kind
	Words []uint64
	Text  []string
	Valid []byte
}

func (c Column) Rows() int {
	if c.Kind == String {
		return len(c.Text)
	}
	return len(c.Words)
}

// Strategy lets the caller choose which representation to try. Auto is the
// general-purpose entry point. Explicit strategies are useful for comparing
// representations at the same tile boundaries. The payload records the
// actual mode per tile.
type Strategy byte

const (
	Auto Strategy = iota
	Raw
	BytePlanes
	IntegerTicks
	SplitTail
	Periodic
	SparseSpikes
	CounterExceptions  // Compare small increments with explicit exceptions for integer tiles.
	XORRowFallback     // Keep full-precision float XOR bytes in row order.
	XORWidthFallback   // Also compare a separate stream of per-XOR byte widths.
	Binary32Fallback   // Benchmark comparison using split reference XOR and repairs.
	Binary32Rows       // Keep each binary32 reference adjacent to its correction.
	Binary32RawSplit   // Benchmark comparison storing references and corrections separately.
	Binary32NarrowRows // Benchmark comparison removing common reference bits.
	Binary32PrefixRows // Benchmark comparison removing common leading reference bytes.
	Binary32Decimal    // Try a caller-specified decimal scale through Float32 rounding.
	TickRepairs        // Try a decimal reference with exact sparse or repeated corrections.
	FloatDictionary    // Try one byte per recurring Float64 word, then use Binary32Rows fallback.
	FrameTicks         // Prefer byte-aligned decimal ticks for blocks compressed together in a frame.
	AdaptiveFrameTicks // Try one sampled fallback after FrameTicks cannot represent a float tile.
	RepairFrameTicks   // Compare one lossless repair candidate against the normal fallback.
)

func (s Strategy) usesFrameTicks() bool {
	return s == FrameTicks || s == AdaptiveFrameTicks || s == RepairFrameTicks
}

func (s Strategy) usesFloatXORFallback() bool {
	switch s {
	case XORRowFallback, XORWidthFallback, Binary32Fallback, Binary32Rows,
		Binary32RawSplit, Binary32NarrowRows, Binary32PrefixRows, Binary32Decimal, TickRepairs:
		return true
	}
	return false
}

type Options struct {
	Strategy Strategy
	TileRows int // Zero lets the encoder choose 512 or 4096 based on the strategy and data.
	Period   int // Sample count per cycle, from an equally spaced series.

	// Decimal enables a trial scale. Every decoded float still matches the
	// input bits. In a quantizing caller, pass the desired quantized values.
	Decimal bool
	Places  uint8

	// MeanSamples is available for Float64 with TickRepairs and Decimal.
	// Zero uses decimal ticks. A positive count describes an arithmetic
	// mean of that many source readings. InferMeanSamples estimates the
	// count per tile. Every returned Float64 bit is preserved in all cases.
	MeanSamples int
}

// Validate checks the encoding options even when a group bypasses QVC.
func (o Options) Validate() error {
	_, err := o.tileRows()
	return err
}

func (o Options) tileRows() (int, error) {
	if o.Strategy > RepairFrameTicks || o.TileRows < 0 || o.TileRows > maxTileRows ||
		o.Places > 19 || o.Period < 0 || o.Period >= maxTileRows ||
		(o.Strategy == Periodic && o.Period < 2) || o.MeanSamples < InferMeanSamples ||
		(o.MeanSamples != 0 && (o.Strategy != TickRepairs || !o.Decimal)) {
		return 0, ErrColumn
	}
	if o.TileRows != 0 {
		return o.TileRows, nil
	}
	if o.Strategy == Periodic || o.Strategy == SparseSpikes || o.Strategy == FloatDictionary {
		return maxTileRows, nil
	}
	return defaultTileRows, nil
}

type mode byte

const (
	rawWords mode = iota
	wordPlanes
	constant
	stateIDs
	stateRuns
	boolBits
	numeric
	ticks
	floatTail
	periodXOR
	impulse
	textRaw
	textIDs
	textRuns
	tickChanges
	smallSteps
	smallStepExceptions
	floatBinary32
	binary32Rows
	binary32RawSplit
	binary32NarrowRows
	binary32PrefixRows
	binary32Decimal
	tickRepairs
	floatDictionary
	frameTicks
)

// Encoder reuses bounded tile workspace across calls. Use one Encoder per
// concurrent caller, or use the package-level Encode function.
type Encoder struct {
	repairBuf                        []byte
	words, values, residuals, packed []uint64
	text                             []string
	patches                          []patch
	adjustments                      []byte
	repairIDs                        map[uint64]byte
	floatIDs                         map[uint64]byte
	floatRowIDs                      []byte
}

func Encode(c Column, options Options) ([]byte, error) {
	return new(Encoder).Append(nil, c, options)
}

// Append appends one complete block. A returned error leaves dst unchanged.
func (e *Encoder) Append(dst []byte, c Column, options Options) ([]byte, error) {
	tileRows, err := options.tileRows()
	if err != nil || !validColumn(c) || c.Kind != Float64 && (options.MeanSamples != 0 || options.Strategy.usesFrameTicks()) {
		return dst, ErrColumn
	}
	if options.TileRows == 0 && c.Valid == nil && c.Rows() > defaultTileRows {
		if (c.Kind == Float64 && options.Decimal &&
			(options.Strategy == Auto || options.Strategy.usesFrameTicks() || options.Strategy.usesFloatXORFallback()) && fewSampledChanges(c.Words)) ||
			(c.Kind == Int64 && options.Strategy == Auto && smallCounterBlock(c.Words)) {
			tileRows = maxTileRows
		}
	}
	start := len(dst)
	out := appendColumnHeader(dst, c.Kind, c.Rows(), tileRows, c.Valid)
	for first := 0; first < c.Rows(); first += tileRows {
		end := min(first+tileRows, c.Rows())
		out = e.appendTile(out, c, options, first, end)
		if len(out)-start > maxBlockBytes {
			return dst, ErrColumn
		}
	}
	return out, nil
}

func appendColumnHeader(dst []byte, kind Kind, rows, tileRows int, valid []byte) []byte {
	out := append(dst, magic...)
	out = append(out, byte(kind))
	flags := byte(0)
	if valid != nil {
		flags = 1
	}
	out = append(out, flags)
	out = binary.AppendUvarint(out, uint64(rows))
	out = binary.AppendUvarint(out, uint64(tileRows))
	return append(out, valid...)
}

func validColumn(c Column) bool {
	rows := c.Rows()
	if c.Kind < Float64 || c.Kind > String || rows > MaxRows ||
		(c.Kind == String && len(c.Words) != 0) || (c.Kind != String && len(c.Text) != 0) ||
		(c.Valid != nil && !validBitmap(c.Valid, rows)) {
		return false
	}
	if c.Kind == Bool {
		for i, v := range c.Words {
			if present(c.Valid, i) && v > 1 {
				return false
			}
		}
	}
	if c.Kind == String {
		total := 0
		for i, v := range c.Text {
			if present(c.Valid, i) {
				if len(v) > maxBlockBytes-total {
					return false
				}
				total += len(v)
			}
		}
	}
	return true
}

func validBitmap(bitmap []byte, rows int) bool {
	return len(bitmap) == (rows+7)/8 &&
		(rows%8 == 0 || bitmap[len(bitmap)-1]>>(rows%8) == 0)
}

func present(bitmap []byte, row int) bool {
	return bitmap == nil || bitmap[row/8]&(1<<(row%8)) != 0
}

func (e *Encoder) appendTile(dst []byte, c Column, o Options, first, end int) []byte {
	if c.Kind == String {
		if c.Valid == nil {
			return appendText(dst, c.Text[first:end], o.Strategy != Raw)
		}
		e.text = e.text[:0]
		for i := first; i < end; i++ {
			if present(c.Valid, i) {
				e.text = append(e.text, c.Text[i])
			}
		}
		out := appendText(dst, e.text, o.Strategy != Raw)
		clear(e.text) // Avoid retaining the caller's strings after the block.
		return out
	}
	words := c.Words[first:end]
	if c.Valid != nil {
		e.words = e.words[:0]
		for i := first; i < end; i++ {
			if present(c.Valid, i) {
				e.words = append(e.words, c.Words[i])
			}
		}
		words = e.words
		if o.Strategy == RepairFrameTicks {
			o.Strategy = FrameTicks
		}
		if len(words) != end-first && o.Strategy == Periodic {
			// The compact value stream skips missing times. Its indices no
			// longer represent equally spaced samples in this tile.
			o.Strategy = Auto
		}
	}
	return e.appendWords(dst, c.Kind, words, o)
}

// Decode reads one complete block. Rows with a clear validity bit have zero
// words or empty strings in the returned column.
func Decode(data []byte) (Column, error) {
	return decode(data, -1)
}

// DecodeRows additionally checks an expected row count supplied by the caller,
// before allocating output for the column.
func DecodeRows(data []byte, expected int) (Column, error) {
	if expected < 0 || expected > MaxRows {
		return Column{}, ErrFormat
	}
	return decode(data, expected)
}

func decode(data []byte, expected int) (Column, error) {
	if len(data) < len(magic) || len(data) > maxBlockBytes || string(data[:len(magic)]) != magic {
		return Column{}, ErrFormat
	}
	r := reader{data: data[len(magic):]}
	kind, flags := Kind(r.byte()), r.byte()
	rows, tileRows := r.count(MaxRows), r.count(maxTileRows)
	if r.bad || kind < Float64 || kind > String || flags > 1 || tileRows < 1 || (expected >= 0 && rows != expected) {
		return Column{}, ErrFormat
	}
	out := Column{Kind: kind}
	if flags&1 != 0 {
		mask := r.take((rows + 7) / 8)
		if r.bad || !validBitmap(mask, rows) {
			return Column{}, ErrFormat
		}
		out.Valid = make([]byte, len(mask))
		copy(out.Valid, mask)
	}
	if kind == String {
		out.Text = make([]string, rows)
	} else {
		out.Words = make([]uint64, rows)
	}
	textBytes := 0
	for first := 0; first < rows; first += tileRows {
		end := min(first+tileRows, rows)
		count := end - first
		if out.Valid != nil {
			count = 0
			for i := first; i < end; i++ {
				if present(out.Valid, i) {
					count++
				}
			}
		}
		if count == 0 {
			continue
		}
		if kind == String {
			readText(&r, out.Text[first:first+count])
			for _, value := range out.Text[first : first+count] {
				if len(value) > maxBlockBytes-textBytes {
					r.bad = true
					break
				}
				textBytes += len(value)
			}
			scatter(out.Text[first:end], out.Valid, first, count)
		} else {
			readWords(&r, kind, out.Words[first:first+count], count == end-first)
			scatter(out.Words[first:end], out.Valid, first, count)
		}
		if r.bad {
			return Column{}, fmt.Errorf("%w at tile starting at row %d", ErrFormat, first)
		}
	}
	if len(r.data) != 0 {
		return Column{}, ErrFormat
	}
	return out, nil
}

// Move values backwards into their original rows without destroying unread
// values in the compact prefix.
func scatter[T any](dst []T, bitmap []byte, first, count int) {
	if count == len(dst) {
		return
	}
	var zero T
	for i := len(dst) - 1; i >= 0; i-- {
		if present(bitmap, first+i) {
			count--
			dst[i] = dst[count]
		} else {
			dst[i] = zero
		}
	}
}

type reader struct {
	data []byte
	bad  bool
}

func (r *reader) take(n int) []byte {
	if n < 0 || n > len(r.data) {
		r.bad = true
		return nil
	}
	part := r.data[:n]
	r.data = r.data[n:]
	return part
}

func (r *reader) byte() byte {
	if data := r.take(1); data != nil {
		return data[0]
	}
	return 0
}

func (r *reader) word() uint64 {
	if data := r.take(8); data != nil {
		return binary.LittleEndian.Uint64(data)
	}
	return 0
}

func (r *reader) uvarint() uint64 {
	value, n := binary.Uvarint(r.data)
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.data = r.data[n:]
	return value
}

func (r *reader) count(limit int) int {
	value := r.uvarint()
	if r.bad || value > uint64(limit) {
		r.bad = true
		return 0
	}
	return int(value)
}
