package columncodec

import (
	"math"
	"testing"
)

// Keep the number of residuals fixed and vary the occupied byte widths.
// This exercises the shared packing stage independently of the predictor.
func BenchmarkResidualEncoding(b *testing.B) {
	for _, tc := range []struct {
		name    string
		value   func(int) uint64
		options residualOptions
	}{
		{"one-byte", func(i int) uint64 { return uint64(i * 73 & 0xff) }, allowPlanes},
		{"two-bytes", func(i int) uint64 { return uint64(i * 73 & 0xffff) }, allowPlanes},
		{"one-exception", func(i int) uint64 {
			if i == defaultTileRows/2 {
				return 1 << 44
			}
			return uint64(i * 73 & 0xff)
		}, allowPlanes},
		{"eight-bytes", func(i int) uint64 { return uint64(i) * 0x9e3779b97f4a7c15 }, allowPlanes},
		{"packed", func(i int) uint64 { return uint64(i % 7) }, allowSimple8b},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var values [defaultTileRows]uint64
			for i := range values {
				values[i] = tc.value(i)
			}
			var e Encoder
			dst := e.appendResiduals(nil, values[:], tc.options)
			b.SetBytes(int64(len(values) * 8))
			b.ReportAllocs()
			for b.Loop() {
				dst = e.appendResiduals(dst[:0], values[:], tc.options)
			}
		})
	}
}

func BenchmarkBinary32Tick(b *testing.B) {
	// Use valid widened input words with and without an exact decimal tick.
	for _, tc := range []struct {
		name   string
		offset float64
	}{{"on-grid", 0}, {"off-grid", 0.007}} {
		b.Run(tc.name, func(b *testing.B) {
			var words [defaultTileRows]uint64
			for i := range words {
				words[i] = math.Float64bits(float64(float32(float64(i+1)/10 + tc.offset)))
			}
			b.ReportAllocs()
			for b.Loop() {
				for _, word := range words {
					binary32Tick(word, 10)
				}
			}
		})
	}
}
