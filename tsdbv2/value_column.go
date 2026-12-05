package tsdbv2

import (
	"fmt"
	"math"
	"slices"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Each part writer owns a valueColumnEncoder. Its scratch may be reused as
// soon as Append has copied the encoded run into the row group's value area.
type valueColumnEncoder struct {
	options columncodec.Options
	encoder columncodec.Encoder
	words   []uint64
}

func (e *valueColumnEncoder) append(dst []byte, values []float64) ([]byte, error) {
	e.words = slices.Grow(e.words[:0], len(values))[:len(values)]
	for i, value := range values {
		e.words[i] = math.Float64bits(value)
	}
	return e.encoder.Append(dst, columncodec.Column{Kind: columncodec.Float64, Words: e.words}, e.options)
}

func decodeValueColumn(payload []byte, rows int, dst []float64) ([]float64, error) {
	column, err := columncodec.DecodeRows(payload, rows)
	if err != nil {
		return dst, fmt.Errorf("%w: value column: %w", errCorrupt, err)
	}
	if column.Kind != columncodec.Float64 || column.Valid != nil {
		return dst, fmt.Errorf("%w: expected a dense Float64 value column", errCorrupt)
	}
	dst = slices.Grow(dst[:0], rows)[:rows]
	for i, word := range column.Words {
		dst[i] = math.Float64frombits(word)
	}
	return dst, nil
}
