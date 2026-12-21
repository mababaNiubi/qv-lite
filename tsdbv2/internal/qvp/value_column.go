package qvp

import (
	"fmt"
	"math"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// 每个 partWriter 独占一份 columnEncoder；编码后的 run 复制进当前行组值区后即可复用暂存缓冲。
type columnEncoder struct {
	kind    columncodec.Kind
	options columncodec.Options
	encoder columncodec.Encoder
	words   []uint64
}

func (e *columnEncoder) appendWords(dst []byte, words []uint64) ([]byte, error) {
	return e.encoder.Append(dst, columncodec.Column{Kind: e.kind, Words: words}, e.options)
}

func (e *columnEncoder) appendFrameTicks(dst []byte, ticks []uint64) ([]byte, error) {
	return e.encoder.AppendFrameTickValues(dst, ticks, e.options.Places, e.options)
}

func (e *columnEncoder) append(dst []byte, values []float64) ([]byte, error) {
	if e.kind != columncodec.Float64 {
		return dst, columncodec.ErrColumn
	}
	e.words = slices.Grow(e.words[:0], len(values))[:len(values)]
	for i, value := range values {
		e.words[i] = math.Float64bits(value)
	}
	return e.appendWords(dst, e.words)
}

func DecodeValueWords(payload []byte, rows int, kind columncodec.Kind) ([]uint64, error) {
	if VariablePayload(kind) {
		return nil, disk.ErrCorrupt
	}
	col, err := DecodeDenseColumn(payload, rows, kind)
	return col.Words, err
}

func DecodeDenseColumn(payload []byte, rows int, kind columncodec.Kind) (columncodec.Column, error) {
	if kind == Dynamic || kind == Structure {
		return DecodeCompound(payload, rows, kind)
	}
	column, err := columncodec.DecodeRows(payload, rows)
	if err != nil {
		return columncodec.Column{}, fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
	}
	if column.Kind != kind || column.Valid != nil {
		return columncodec.Column{}, fmt.Errorf("%w: expected dense kind %d, found %d", disk.ErrCorrupt, kind, column.Kind)
	}
	for _, v := range column.Text {
		if len(v) > MaxTextBytes {
			return columncodec.Column{}, fmt.Errorf("%w: stored text length %d", disk.ErrCorrupt, len(v))
		}
	}
	return column, nil
}

func FloatValues(dst []float64, words []uint64) []float64 {
	dst = slices.Grow(dst[:0], len(words))[:len(words)]
	for i, word := range words {
		dst[i] = math.Float64frombits(word)
	}
	return dst
}

func DecodeValueColumn(payload []byte, rows int, dst []float64) ([]float64, error) {
	words, err := DecodeValueWords(payload, rows, columncodec.Float64)
	if err != nil {
		return dst, err
	}
	return FloatValues(dst, words), nil
}
