package columncodec

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func TestTickRepairs(t *testing.T) {
	words := make([]uint64, 97)
	differences := [...]int64{0, 1 << 33, -(1 << 33)}
	for i := range words {
		base := math.Float64bits(float64((i%97-48)*211) / 1000)
		words[i] = base + uint64(differences[i%len(differences)])
	}
	words[48] = 1 << 63 // keep the sign of zero even when the integer reference is zero
	valid := bytes.Repeat([]byte{0xff}, (len(words)+7)/8)
	valid[len(valid)-1] = 1
	valid[3] &^= 1 << 3
	c := Column{Kind: Float64, Words: words, Valid: valid}
	options := Options{Strategy: TickRepairs, Decimal: true, Places: 3}
	encoded := assertRoundTrip(t, c, options)
	if firstMode(encoded) != tickRepairs {
		t.Fatal("repeated exact displacements did not use the dictionary")
	}
	if _, err := Decode(encoded[:len(encoded)-1]); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted a missing row ID")
	}
	encoded[len(encoded)-1] = 255
	if _, err := Decode(encoded); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted an out-of-range row ID")
	}

	baseline := options
	baseline.Strategy = XORRowFallback
	words[13] = 0x7ff8000000000421 // retain the original NaN payload through fallback
	if got := assertRoundTrip(t, c, options); !bytes.Equal(got, assertRoundTrip(t, c, baseline)) {
		t.Fatal("a nonfinite input did not retain the baseline stream")
	}
	for i := range words {
		words[i] = math.Float64bits(float64(25_000+i) / 1000)
	}
	if got := assertRoundTrip(t, c, options); !bytes.Equal(got, assertRoundTrip(t, c, baseline)) {
		t.Fatal("the exact decimal path changed")
	}
	for i := 0; i < 30; i += 3 {
		words[i] += uint64(i + 1)
	}
	encoded = assertRoundTrip(t, c, options)
	if firstMode(encoded) != tickRepairs {
		t.Fatal("expected the sparse repair stream")
	}
	prepared, ok := new(Encoder).appendTickRepairs(nil, words, options.Places)
	if !ok {
		t.Fatal("sparse repair candidate did not fit")
	}
	r := reader{data: prepared[2:]}
	readWords(&r, Int64, make([]uint64, len(words)), true)
	if r.byte() != sparseTickRepairs || r.bad {
		t.Fatal("sparse repairs unnecessarily used one ID per value")
	}
}

func TestTickRepairBitmap(t *testing.T) {
	words := make([]uint64, 97)
	for i := range words {
		words[i] = math.Float64bits(float64(25_000+i) / 1000)
		if i%3 == 0 {
			words[i] += uint64(i + 1)
		}
	}
	options := Options{Strategy: TickRepairs, Decimal: true, Places: 3}
	encoded := assertRoundTrip(t, Column{Kind: Float64, Words: words}, options)
	if firstMode(encoded) != tickRepairs {
		t.Fatal("expected a tick repair stream")
	}
	if _, err := Decode(encoded[:len(encoded)-1]); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted a missing bitmap repair")
	}
	body, ok := new(Encoder).appendTickRepairs(nil, words, options.Places)
	if !ok {
		t.Fatal("bitmap repair candidate did not fit")
	}
	r := reader{data: body[2:]}
	readWords(&r, Int64, make([]uint64, len(words)), true)
	if r.byte() != bitmapTickRepairs || r.bad {
		t.Fatal("expected a shorter bitmap in place of row gaps")
	}
	r.data[len(words)/8] |= 0x80 // a position beyond the last row
	r = reader{data: body[1:]}
	readTickRepairs(&r, words)
	if !r.bad {
		t.Fatal("accepted a bitmap position outside the group")
	}
}
