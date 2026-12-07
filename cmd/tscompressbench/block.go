package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

type columnType byte

const (
	timestampColumn columnType = iota + 1
	integerColumn
	floatColumn
	boolColumn
	stringColumn
)

type column struct {
	kind  columnType
	words []uint64 // IEEE-754 bit patterns for float64, 0 or 1 for bools.
	text  []string
	valid []byte // nil means all rows are valid. A set bit means valid.
}

func (c column) rows() int { return len(c.words) + len(c.text) }

func (c column) isValid(i int) bool { return c.valid == nil || c.valid[i/8]&(1<<(i%8)) != 0 }

func (c column) resize(n int) column {
	if c.kind == stringColumn {
		c.text = grow(c.text, n)
	} else {
		c.words = grow(c.words, n)
	}
	return c
}

func grow[T any](buf []T, n int) []T {
	return slices.Grow(buf[:0], n)[:n]
}

type stageOne byte

const (
	nullBlock stageOne = iota
	numericTiles
	numericDictionary
	boolBits
	boolRuns
	stringLengths
	stringPrefix
	stringDictionary
	numericRaw
	timestampScaled
	floatMixedTiles
)

func (s stageOne) String() string {
	return [...]string{"null", "tiles", "numeric-dict", "bool-bits", "bool-runs", "string-lengths", "string-prefix", "string-dict", "raw-int", "scaled-time", "decimal-tiles"}[s]
}

type stageTwo byte

const (
	plain stageTwo = iota
	zstdFrame
	lz4Block
)

func (s stageTwo) String() string { return [...]string{"none", "zstd", "lz4"}[s] }

// The prototype stores a 16-byte fixed header, then a 13-byte extension
// containing tile rows, control bytes, main bytes, and the decimal scale.
// The bitmap sits outside stage two. Patch bytes occupy the rest of stage one.
const (
	fixedHeader = 16
	headerSize  = 29
	maxRows     = 65536
	maxPayload  = 64 << 20
	noScale     = 0xff
)

var errBlock = errors.New("invalid experimental column block")

type byteReader struct {
	b   []byte
	err error
}

func (r *byteReader) take(n int) []byte {
	if n < 0 || n > len(r.b) {
		r.err = errBlock
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *byteReader) octet() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *byteReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errBlock
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *byteReader) word() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

type twoStage struct {
	tileRows     int
	fullScan     bool
	byteIDs      bool
	entropyGate  bool
	timeScale    bool
	decimalTiles bool
	compressor   stageTwo
	zenc         *zstd.Encoder
	zdec         *zstd.Decoder
	lz4          lz4.Compressor

	control, main, patch, payload, packed, block []byte
	decoded                                      []byte
	values, scaled, residuals                    []uint64
	numericDict                                  map[uint64]byte
	textDict                                     map[string]byte
	textEntries                                  []string
	output                                       column
}

func newTwoStage(tileRows int, fullScan bool, compressor stageTwo, level zstd.EncoderLevel) (*twoStage, error) {
	e := &twoStage{tileRows: tileRows, fullScan: fullScan, compressor: compressor,
		numericDict: make(map[uint64]byte), textDict: make(map[string]byte)}
	if compressor != zstdFrame {
		return e, nil
	}
	// Match the production Zstd settings except when the benchmark varies level.
	var err error
	e.zenc, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20),
		zstd.WithLowerEncoderMem(true), zstd.WithZeroFrames(true), zstd.WithEncoderLevel(level))
	if err != nil {
		return nil, err
	}
	e.zdec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(maxPayload), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		e.zenc.Close()
		return nil, err
	}
	return e, nil
}

func (e *twoStage) close() {
	if e.zenc != nil {
		e.zenc.Close()
		e.zdec.Close()
	}
}

func (e *twoStage) encode(c column) ([]byte, error) {
	e.control, e.main, e.patch = e.control[:0], e.main[:0], e.patch[:0]
	codec, scale := nullBlock, byte(noScale)
	if c.valid == nil || slices.ContainsFunc(c.valid, func(b byte) bool { return b != 0 }) {
		switch c.kind {
		case stringColumn:
			codec = e.encodeStrings(c)
		default:
			words := c.words
			if c.valid != nil {
				e.values = grow(e.values, len(words))
				first := 0
				for !c.isValid(first) {
					first++
				}
				previous := words[first]
				for i, v := range words {
					if c.isValid(i) {
						previous = v
					}
					e.values[i] = previous
				}
				words = e.values
			}
			if c.kind == boolColumn {
				codec = e.encodeBools(words)
			} else {
				codec, scale = e.encodeNumeric(c.kind, words)
			}
		}
	}
	payloadSize := len(e.control) + len(e.main) + len(e.patch)
	if payloadSize > maxPayload {
		return nil, fmt.Errorf("stage one exceeds %d bytes", maxPayload)
	}
	bitmap := c.valid
	if codec == nullBlock {
		bitmap = nil
	}
	e.block = grow(e.block, headerSize+len(bitmap))
	copy(e.block[headerSize:], bitmap)
	stage := plain
	// Very small payloads rarely repay a compression call and a frame header.
	if e.compressor != plain && codec != numericRaw && payloadSize >= 64 {
		e.payload = append(e.payload[:0], e.control...)
		e.payload = append(e.payload, e.main...)
		e.payload = append(e.payload, e.patch...)
		switch e.compressor {
		case zstdFrame:
			e.packed = e.zenc.EncodeAll(e.payload, e.packed[:0])
		case lz4Block:
			e.packed = grow(e.packed, lz4.CompressBlockBound(payloadSize))
			n, err := e.lz4.CompressBlock(e.payload, e.packed)
			if err != nil {
				return nil, err
			}
			e.packed = e.packed[:n]
		}
		if len(e.packed) > 0 && int64(len(e.packed))*100 < int64(payloadSize)*98 {
			stage = e.compressor
			e.block = append(e.block, e.packed...)
		}
	}
	if stage == plain {
		e.block = append(e.block, e.control...)
		e.block = append(e.block, e.main...)
		e.block = append(e.block, e.patch...)
	}
	h := e.block[:headerSize]
	h[0], h[1] = 'Q', 1
	binary.LittleEndian.PutUint32(h[2:], uint32(c.rows()))
	h[6], h[7], h[8], h[9] = byte(c.kind), 0, byte(codec), byte(stage)
	if bitmap != nil {
		h[7] = 1
	}
	binary.LittleEndian.PutUint32(h[10:], uint32(payloadSize))
	binary.LittleEndian.PutUint16(h[14:], headerSize-fixedHeader)
	binary.LittleEndian.PutUint32(h[16:], uint32(e.tileRows))
	binary.LittleEndian.PutUint32(h[20:], uint32(len(e.control)))
	binary.LittleEndian.PutUint32(h[24:], uint32(len(e.main)))
	h[28] = scale
	return e.block, nil
}

func (e *twoStage) decode(block []byte) (column, error) {
	if len(block) < headerSize || block[0] != 'Q' || block[1] != 1 ||
		binary.LittleEndian.Uint16(block[14:]) != headerSize-fixedHeader {
		return column{}, errBlock
	}
	rows := int(binary.LittleEndian.Uint32(block[2:]))
	kind, flags, codec, stage := columnType(block[6]), block[7], stageOne(block[8]), stageTwo(block[9])
	size := int(binary.LittleEndian.Uint32(block[10:]))
	tile := int(binary.LittleEndian.Uint32(block[16:]))
	controlSize := int(binary.LittleEndian.Uint32(block[20:]))
	mainSize := int(binary.LittleEndian.Uint32(block[24:]))
	scale := block[28]
	if rows < 1 || rows > maxRows || kind < timestampColumn || kind > stringColumn ||
		flags > 1 || size < 0 || size > maxPayload || tile < 1 || tile > maxRows ||
		controlSize < 0 || controlSize > size || mainSize < 0 || mainSize > size-controlSize ||
		(scale != noScale && (kind != floatColumn || int(scale) >= len(decimalScales) || codec != numericTiles)) {
		return column{}, errBlock
	}
	if e.output.kind != kind {
		e.output = column{kind: kind}
	}
	e.output = e.output.resize(rows)
	e.output.valid = nil
	payload := block[headerSize:]
	if flags != 0 {
		n := (rows + 7) / 8
		if n > len(payload) {
			return column{}, errBlock
		}
		e.output.valid, payload = payload[:n], payload[n:]
	}
	if codec == nullBlock {
		if stage != plain || size != 0 || flags != 0 || len(payload) != 0 {
			return column{}, errBlock
		}
		e.valuesBitmap(rows)
		return e.output, nil
	}
	if stage != plain {
		e.decoded = grow(e.decoded, size)
		switch stage {
		case zstdFrame:
			if e.zdec == nil {
				return column{}, errBlock
			}
			var err error
			e.decoded, err = e.zdec.DecodeAll(payload, e.decoded[:0])
			if err != nil {
				return column{}, err
			}
		case lz4Block:
			n, err := lz4.UncompressBlock(payload, e.decoded)
			if err != nil || n != size {
				return column{}, errBlock
			}
		default:
			return column{}, errBlock
		}
		payload = e.decoded
	}
	if len(payload) != size {
		return column{}, errBlock
	}
	control := byteReader{b: payload[:controlSize]}
	main := byteReader{b: payload[controlSize : controlSize+mainSize]}
	patch := byteReader{b: payload[controlSize+mainSize:]}
	var ok bool
	switch kind {
	case stringColumn:
		ok = e.decodeStrings(codec, &control, &main)
	case boolColumn:
		ok = decodeBools(e.output.words, codec, &control, &main)
	default:
		ok = e.decodeNumeric(codec, tile, scale, &control, &main, &patch)
	}
	if !ok || control.err != nil || main.err != nil || patch.err != nil ||
		len(control.b)+len(main.b)+len(patch.b) != 0 {
		return column{}, errBlock
	}
	return e.output, nil
}

func (e *twoStage) valuesBitmap(rows int) {
	// ALL_NULL has no serialized bitmap. Reuse a scratch bitmap for the result.
	e.decoded = grow(e.decoded, (rows+7)/8)
	clear(e.decoded)
	e.output.valid = e.decoded
}
