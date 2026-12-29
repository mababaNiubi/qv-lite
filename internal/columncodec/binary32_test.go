package columncodec

import (
	"bytes"

	"errors"
	"math"
	"testing"
)

func TestBinary32Decimal(t *testing.T) {
	words := make([]uint64, 512)
	for i := range words {
		words[i] = math.Float64bits(float64(float32(float64(213+i/47) / 10)))
	}
	input := Column{Kind: Float64, Words: words}
	options := Options{Strategy: FrameTicks, Decimal: true, Places: 1}
	encoded := assertRoundTrip(t, input, options)
	if firstMode(encoded) != binary32Decimal {
		t.Fatal("expected exact Float32 rounding to recover the decimal integers")
	}
	if _, err := Decode(encoded[:len(encoded)-1]); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted shortened Float32 decimal data")
	}
	// A value outside the source grid between the preflight samples should
	// keep its original bits through the standard fallback.
	words[13]++
	fallback := assertRoundTrip(t, input, options)
	options.Strategy = Auto
	if raw := assertRoundTrip(t, input, options); !bytes.Equal(raw, fallback) {
		t.Fatal("an off-grid value changed the fallback bytes")
	}
}

func TestVariableResidualWidths(t *testing.T) {
	words := make([]uint64, 130)
	for i := range words {
		words[i] = uint64(i % 128)
		if i%2 != 0 {
			words[i] |= 1 << 54
		}
	}
	encoded := new(Encoder).appendResiduals(nil, words, allowByteWidths)
	if encoded[0] != residualWidths {
		t.Fatal("did not select the shorter variable-width layout")
	}
	r := reader{data: encoded}
	decoded := make([]uint64, len(words))
	readResiduals(&r, decoded)
	if r.bad || len(r.data) != 0 {
		t.Fatal("invalid residual width readback")
	}
	for i, want := range words {
		if decoded[i] != want {
			t.Fatalf("row %d changed", i)
		}
	}
	encoded[1] = 9
	r = reader{data: encoded}
	readResiduals(&r, decoded)
	if !r.bad {
		t.Fatal("accepted a width greater than eight bytes")
	}
}
