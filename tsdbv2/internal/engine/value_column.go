package engine

import (
	"fmt"
	"math"
	"slices"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Each part writer owns a valueColumnEncoder. Its scratch may be reused as
// soon as Append has copied the encoded run into the row group's value area.
type valueColumnEncoder struct {
	kind    columncodec.Kind
	options columncodec.Options
	encoder columncodec.Encoder
	words   []uint64
}

// Legacy float-only writers and unconfigured test builders use the zero kind.
func scalarKind(kind columncodec.Kind) columncodec.Kind {
	if kind == 0 {
		return columncodec.Float64
	}
	return kind
}

func (e *valueColumnEncoder) appendWords(dst []byte, words []uint64) ([]byte, error) {
	return e.encoder.Append(dst, columncodec.Column{Kind: scalarKind(e.kind), Words: words}, e.options)
}

func (e *valueColumnEncoder) append(dst []byte, values []float64) ([]byte, error) {
	if scalarKind(e.kind) != columncodec.Float64 {
		return dst, columncodec.ErrColumn
	}
	e.words = slices.Grow(e.words[:0], len(values))[:len(values)]
	for i, value := range values {
		e.words[i] = math.Float64bits(value)
	}
	return e.appendWords(dst, e.words)
}

func decodeValueWords(payload []byte, rows int, kind columncodec.Kind) ([]uint64, error) {
	if variablePayload(kind) {
		return nil, errCorrupt
	}
	col, err := decodeDenseColumn(payload, rows, kind)
	return col.Words, err
}

func decodeDenseColumn(payload []byte, rows int, kind columncodec.Kind) (columncodec.Column, error) {
	if kind == compoundDynamic || kind == compoundStructure {
		return decodeCompound(payload, rows, kind)
	}
	column, err := columncodec.DecodeRows(payload, rows)
	if err != nil {
		return columncodec.Column{}, fmt.Errorf("%w: value column: %w", errCorrupt, err)
	}
	if column.Kind != scalarKind(kind) || column.Valid != nil {
		return columncodec.Column{}, fmt.Errorf("%w: expected dense kind %d, found %d", errCorrupt, scalarKind(kind), column.Kind)
	}
	for _, v := range column.Text {
		if len(v) > MaxTextBytes {
			return columncodec.Column{}, fmt.Errorf("%w: stored text length %d", errCorrupt, len(v))
		}
	}
	return column, nil
}

func floatValues(dst []float64, words []uint64) []float64 {
	dst = slices.Grow(dst[:0], len(words))[:len(words)]
	for i, word := range words {
		dst[i] = math.Float64frombits(word)
	}
	return dst
}

func decodeValueColumn(payload []byte, rows int, dst []float64) ([]float64, error) {
	words, err := decodeValueWords(payload, rows, columncodec.Float64)
	if err != nil {
		return dst, err
	}
	return floatValues(dst, words), nil
}
