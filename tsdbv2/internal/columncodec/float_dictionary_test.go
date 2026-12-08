package columncodec

import (
	"bytes"
	"math"
	"testing"
)

func TestFloatDictionaryExactValues(t *testing.T) {
	words := make([]uint64, 1_024)
	patterns := [maxFloatDictionaryEntries]uint64{0, 1 << 63, 0x7ff8000000000001, 0x7ff8000000000002}
	for i := 4; i < len(patterns); i++ {
		patterns[i] = math.Float64bits(float64(i) / 10)
	}
	valid := bytes.Repeat([]byte{0xff}, len(words)/8)
	valid[len(valid)-1] = 0xfe // Keep all 256 words and one missing row.
	for i := range words {
		words[i] = patterns[i%len(patterns)]
	}
	c := Column{Kind: Float64, Words: words, Valid: valid}
	encoded := assertRoundTrip(t, c, Options{Strategy: FloatDictionary})
	if firstMode(encoded) != floatDictionary || tileRowsInTest(encoded) != maxTileRows {
		t.Fatal("expected one dictionary tile")
	}
	if _, err := Decode(encoded[:len(encoded)-1]); err == nil {
		t.Fatal("accepted a truncated dictionary table")
	}

	// The two-value tile has a one-byte count followed by one ID per row.
	data := assertRoundTrip(t, Column{Kind: Float64, Words: []uint64{0, 1, 0, 1}}, Options{Strategy: FloatDictionary})
	if firstMode(data) != floatDictionary {
		t.Fatal("expected a two-value dictionary")
	}
	data[len(data)-2*8-4] = 2
	if _, err := Decode(data); err == nil {
		t.Fatal("accepted an ID beyond the dictionary table")
	}
}

func TestFloatDictionaryFallbackPreservesBytes(t *testing.T) {
	words := make([]uint64, 512)
	for i := range words {
		words[i] = math.Float64bits(float64(i) / 3)
	}
	c := Column{Kind: Float64, Words: words}
	options := Options{Strategy: FloatDictionary, Decimal: true, Places: 3, TileRows: 512}
	dictionary := assertRoundTrip(t, c, options)
	options.Strategy = Binary32Rows
	if baseline := assertRoundTrip(t, c, options); !bytes.Equal(dictionary, baseline) {
		t.Fatal("rejected dictionary changed fallback bytes")
	}
}

func TestFloatDictionaryCosts(t *testing.T) {
	// Reuse one encoder across a rejected table, an accepted table, and the
	// count-width and ID limits. Compare with the exact on-disk byte formula.
	enc := new(Encoder)
	for _, rows := range []int{3, 4, 5, 7, 145, 146, 147, 150, 292, 293, 4096} {
		for _, entries := range []int{2, 3, 6, 127, 128, 129, 131, 255, 256, 257} {
			if entries > rows {
				continue
			}
			words := make([]uint64, rows)
			for i := range words {
				words[i] = uint64(i % entries)
			}
			prefix := []byte{0x5a}
			data, ok := enc.appendFloatDictionary(prefix, words)
			cost := rows + 8*entries + varintSize(uint64(entries))
			want := entries <= maxFloatDictionaryEntries && cost < 8*rows
			if ok != want || data[0] != prefix[0] || (ok && len(data) != len(prefix)+1+cost) || (!ok && !bytes.Equal(data, prefix)) {
				t.Fatalf("rows=%d entries=%d, dictionary=%v want=%v, size=%d", rows, entries, ok, want, len(data))
			}
		}
	}
}
