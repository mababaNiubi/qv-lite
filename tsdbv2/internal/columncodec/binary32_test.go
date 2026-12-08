package columncodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func TestBinary32NarrowRows(t *testing.T) {
	for _, width := range []int{1, 2, 3, 4} {
		var words [19]uint64
		base := uint32(0x3f800000)
		span := uint32(1) << (8*(width-1) + 2)
		for i := range words {
			code := base + uint32(i%2)*span
			words[i] = restoreBinary32(code, byte(i%4))
		}
		rows := assertRoundTrip(t, Column{Kind: Float64, Words: words[:]}, Options{Strategy: Binary32NarrowRows})
		if firstMode(rows) != binary32NarrowRows {
			t.Fatalf("expected %d-byte narrow row tokens", width)
		}
		payload, ok := new(Encoder).appendBinary32(nil, words[:], binary32NarrowRows)
		if !ok || payload[1] != byte(width) || payload[2] != 2 || len(payload) != 7+width*len(words) {
			t.Fatalf("incorrect %d-byte narrow layout: %v", width, payload)
		}
		if _, err := Decode(rows[:len(rows)-1]); !errors.Is(err, ErrFormat) {
			t.Fatal("accepted a truncated narrow row token")
		}
		binary.LittleEndian.PutUint32(payload[3:7], math.MaxUint32)
		r := reader{data: payload[1:]}
		readNarrowBinary32(&r, words[:])
		if !r.bad {
			t.Fatal("accepted an invalid binary32 reference")
		}
	}
	for _, adjusted := range []byte{0, 3} {
		var words [19]uint64
		for i := range words {
			words[i] = restoreBinary32(0x3f800000+uint32(i%2)*0x80000000, adjusted)
		}
		input := Column{Kind: Float64, Words: words[:]}
		raw := assertRoundTrip(t, input, Options{Strategy: Binary32Rows})
		narrow := assertRoundTrip(t, input, Options{Strategy: Binary32NarrowRows})
		if firstMode(raw) != binary32Rows || !bytes.Equal(raw, narrow) {
			t.Fatal("a wide span must retain the original row stream")
		}
	}
}

func TestBinary32PrefixRows(t *testing.T) {
	var words [19]uint64
	for i := range words {
		code := uint32(0x41000000) | uint32(i%2)*0x00654321
		words[i] = restoreBinary32(code, byte(i%4))
	}
	input := Column{Kind: Float64, Words: words[:]}
	rows := assertRoundTrip(t, input, Options{Strategy: Binary32PrefixRows})
	if firstMode(rows) != binary32PrefixRows {
		t.Fatal("expected three unchanged value bytes and one correction byte")
	}
	payload, ok := new(Encoder).appendBinary32(nil, words[:], binary32PrefixRows)
	if !ok || len(payload) != 7+4*len(words) || !bytes.Equal(payload[11:15], []byte{0x21, 0x43, 0x65, 1}) {
		t.Fatal("prefix removal changed the remaining bytes")
	}
	payload[3] = 1 // a nonzero prefix byte overlaps the stored row suffix
	r := reader{data: payload[1:]}
	readPrefixBinary32(&r, words[:])
	if !r.bad {
		t.Fatal("accepted an overlapping binary32 prefix")
	}
}

func TestBinary32Decimal(t *testing.T) {
	words := make([]uint64, 512)
	for i := range words {
		words[i] = math.Float64bits(float64(float32(float64(213+i/47) / 10)))
	}
	input := Column{Kind: Float64, Words: words}
	options := Options{Strategy: Binary32Decimal, Decimal: true, Places: 1}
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
	options.Strategy = Binary32Rows
	if raw := assertRoundTrip(t, input, options); !bytes.Equal(raw, fallback) {
		t.Fatal("an off-grid value changed the fallback bytes")
	}
}

func TestBinary32ExactCorrections(t *testing.T) {
	words := make([]uint64, 67)
	for i := range words {
		base := math.Float64bits(float64(float32(float64(i%19) / 3)))
		words[i] = base + uint64(int64(i%7)-3)
		if base == 0 {
			words[i] = base
		}
	}
	words[19] = 1 << 63 // negative zero
	options := Options{Strategy: Binary32Fallback}
	input := Column{Kind: Float64, Words: words}
	encoded := assertRoundTrip(t, input, options)
	if firstMode(encoded) != floatBinary32 {
		t.Fatal("narrow adjustments did not use the binary32 mode")
	}
	corrupted := bytes.Clone(encoded)
	corrupted[len(corrupted)-1] |= 0x80
	if _, err := Decode(corrupted); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted nonzero padding in binary32 adjustments")
	}
	if _, err := Decode(encoded[:len(encoded)-1]); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted truncated binary32 adjustments")
	}
	words[20] = math.Float64bits(1) + 256 // between the sampled rows
	if firstMode(assertRoundTrip(t, input, options)) == floatBinary32 {
		t.Fatal("accepted an out-of-range adjustment between sampled rows")
	}
	words[20] = 0x7ff8123456789876
	if firstMode(assertRoundTrip(t, input, options)) == floatBinary32 {
		t.Fatal("a nonfinite value must use the existing exact float path")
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

func TestBinary32RawLayouts(t *testing.T) {
	for _, adjusted := range []bool{false, true} {
		var words [39]uint64
		for i := range words {
			words[i] = math.Float64bits(float64(float32(float64(i-12) / 3)))
			if adjusted && words[i] != 0 {
				words[i] += uint64(int64(i%7) - 3)
			}
		}
		words[len(words)-1] = 1 << 63 // signed zero stays exact
		input := Column{Kind: Float64, Words: words[:]}
		rows := assertRoundTrip(t, input, Options{Strategy: Binary32Rows})
		split := assertRoundTrip(t, input, Options{Strategy: Binary32RawSplit})
		if firstMode(rows) != binary32Rows || firstMode(split) != binary32RawSplit || len(rows) != len(split) {
			t.Fatal("expected equal-size binary32 byte layouts")
		}
		for _, data := range [][]byte{rows, split} {
			if _, err := Decode(data[:len(data)-1]); !errors.Is(err, ErrFormat) {
				t.Fatal("accepted truncated raw binary32 data")
			}
		}
	}
	words := make([]uint64, 33)
	for i := range words {
		words[i] = math.Float64bits(float64(i + 1))
	}
	words[13] += 256 // passes the first, middle and last row checks
	input := Column{Kind: Float64, Words: words}
	if firstMode(assertRoundTrip(t, input, Options{Strategy: Binary32Rows})) == binary32Rows {
		t.Fatal("failed row did not roll back the binary32 append")
	}
}
