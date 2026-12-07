package main

import (
	"encoding/binary"
	"math/bits"
	"slices"
	"testing"
)

const xorMatchPrefixMask = uint64(1)<<40 - 1

type xorMatchEntry struct {
	word uint64
	used bool
}

type xorMatchHistory [256]xorMatchEntry

func (h *xorMatchHistory) entry(word uint64) *xorMatchEntry {
	return &h[((word&xorMatchPrefixMask)*0x9e3779b97f4a7c15)>>56]
}

func (h *xorMatchHistory) matchBytes(word uint64) int {
	entry := h.entry(word)
	if !entry.used || (entry.word^word)&xorMatchPrefixMask != 0 {
		return 0
	}
	return bits.TrailingZeros64(entry.word^word) / 8
}

// Offer XOR only when its emitted bytes have a longer match than a literal
// row. The table approximates matches starting at an earlier row, not all
// Zstd matches. Keep the bitset only when the approximate gain can pay for it.
func appendFieldXORMatches(dst []byte, words []uint64) []byte {
	var history xorMatchHistory
	var selected [fieldLayoutTileRows]uint64
	var choices [fieldLayoutTileRows / 8]byte
	var previous uint64
	var gain int
	for i, word := range words {
		residual := word ^ previous
		previous = word
		encoded := word
		if improvement := history.matchBytes(residual) - history.matchBytes(word); improvement > 0 {
			choices[i/8] |= 1 << (i % 8)
			encoded = residual
			gain += improvement
		}
		selected[i] = encoded
		*history.entry(encoded) = xorMatchEntry{word: encoded, used: true}
		if i == 63 && gain == 0 {
			break // no candidate match in a short contiguous sample
		}
	}
	choiceBytes := (len(words) + 7) / 8
	if gain > choiceBytes {
		dst = append(dst, 1)
		dst = append(dst, choices[:choiceBytes]...)
		words = selected[:len(words)]
	} else {
		dst = append(dst, 0)
	}
	for _, word := range words {
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst
}

// A reserved word represents an all-zero XOR. Every other word is literal,
// so a value recurring after a different value keeps its original bytes.
func appendFieldXORRepeats(dst []byte, words []uint64) []byte {
	var hasZero, hasOnes, repeats bool
	for i, word := range words {
		hasZero = hasZero || word == 0
		hasOnes = hasOnes || word == ^uint64(0)
		repeats = repeats || i > 0 && word == words[i-1]
	}
	mode, marker := byte(0), uint64(0)
	if repeats {
		if !hasZero {
			mode = 2
		} else if !hasOnes {
			mode, marker = 3, ^uint64(0)
		}
	}
	dst = append(dst, mode)
	for i, word := range words {
		if mode != 0 && i > 0 && word == words[i-1] {
			word = marker
		}
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst
}

func fieldXORChoiceCodec(name string, appendTile func([]byte, []uint64) []byte) floatProbeCodec {
	var out []byte
	decoded := column{kind: floatColumn}
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		out = out[:0]
		for first := 0; first < len(f.words); first += fieldLayoutTileRows {
			out = appendTile(out, f.words[first:min(first+fieldLayoutTileRows, len(f.words))])
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows {
			return column{}, errBlock
		}
		decoded = decoded.resize(rows)
		r := byteReader{b: b}
		for first := 0; first < rows; first += fieldLayoutTileRows {
			group := decoded.words[first:min(first+fieldLayoutTileRows, rows)]
			var choices []byte
			mode := r.octet()
			var marker uint64
			switch mode {
			case 0, 2:
			case 3:
				marker = ^uint64(0)
			case 1:
				choices = r.take((len(group) + 7) / 8)
				if r.err != nil || (len(group)%8 != 0 && choices[len(choices)-1]>>uint(len(group)%8) != 0) {
					return column{}, errBlock
				}
			default:
				return column{}, errBlock
			}
			var previous uint64
			for i := range group {
				word := r.word()
				if choices != nil && choices[i/8]&(1<<(i%8)) != 0 {
					word ^= previous
				} else if mode >= 2 && word == marker {
					if i == 0 {
						return column{}, errBlock
					}
					word = previous
				}
				group[i], previous = word, word
			}
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

func TestFieldXORMatchRoundTrip(t *testing.T) {
	words := make([]uint64, fieldLayoutTileRows+31)
	for i := range words {
		// Every three rows include a predictable adjacent XOR, but the raw
		// words and neighboring transitions differ.
		words[i] = uint64(i/3) << 12
		if i%3 == 1 {
			words[i] ^= 1
		}
	}
	f := fixture{column: column{kind: floatColumn, words: words}}
	codec := fieldXORChoiceCodec("match", appendFieldXORMatches)
	body, err := codec.encode(f)
	if err != nil || body[0] != 1 {
		t.Fatalf("expected the match test to exercise mixed XOR rows: %v", err)
	}
	decoded, err := codec.decode(body, len(words))
	if err != nil || !slices.Equal(words, decoded.words) {
		t.Fatalf("XOR match probe changed input bits: %v", err)
	}
	if _, err := codec.decode(body[:len(body)-1], len(words)); err == nil {
		t.Fatal("accepted a truncated tile")
	}
}

func TestFieldXORRepeatsRoundTrip(t *testing.T) {
	codec := fieldXORChoiceCodec("repeat", appendFieldXORRepeats)
	for _, tc := range []struct {
		words []uint64
		mode  byte
	}{
		{[]uint64{1 << 63, 7, 7, ^uint64(0), 42, 42}, 2},
		{[]uint64{0, 0, 7, 7, 1 << 63, 42, 42}, 3},
		{[]uint64{0, ^uint64(0), ^uint64(0), 7, 42}, 0},
	} {
		body, err := codec.encode(fixture{column: column{kind: floatColumn, words: tc.words}})
		if err != nil || body[0] != tc.mode {
			t.Fatalf("expected a safe marker for %x: %v", tc.words, err)
		}
		decoded, err := codec.decode(body, len(tc.words))
		if err != nil || !slices.Equal(tc.words, decoded.words) {
			t.Fatalf("repeat-only XOR changed bits: %v", err)
		}
	}
}
