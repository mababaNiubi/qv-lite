package main

import (
	"encoding/binary"
	"math/bits"
	"slices"
	"testing"
)

// A known row count, one signed base, and at most one byte per offset.
// As soon as the span cannot beat the independent payload, stop scanning.
func appendCompactPairOffsets(words []uint64, budget int) []byte {
	span := compactPairSpan(len(words), budget)
	low, high := int64(words[0]), int64(words[0])
	for _, word := range words[1:] {
		low = min(low, int64(word))
		high = max(high, int64(word))
		if uint64(high)-uint64(low) > span {
			return nil
		}
	}
	return appendPairOffsetsWithinSpan(words, budget, low, high)
}

// Even a one-byte base and a one-byte width must leave the candidate
// strictly smaller than the current payload.
func compactPairSpan(rows, budget int) uint64 {
	width := min(8, max(0, budget-3)*8/rows)
	return (uint64(1) << width) - 1
}

func appendPairOffsetsWithinSpan(words []uint64, budget int, low, high int64) []byte {
	width := bits.Len64(uint64(high) - uint64(low))
	dst := binary.AppendVarint([]byte{byte(width)}, low)
	packedBytes := (width*len(words) + 7) / 8
	if len(dst)+packedBytes >= budget {
		return nil
	}
	if width == 0 {
		return dst
	}
	var pending uint16
	var used int
	for _, word := range words {
		pending |= uint16(word-uint64(low)) << used
		used += width
		if used >= 8 {
			dst = append(dst, byte(pending))
			pending >>= 8
			used -= 8
		}
	}
	if used > 0 {
		dst = append(dst, byte(pending))
	}
	return dst
}

func readCompactPairOffsets(data []byte, rows int, store func(int, uint64)) error {
	r := byteReader{b: data}
	width := int(r.octet())
	base, n := binary.Varint(r.b)
	if r.err != nil || width > 8 || n <= 0 || len(r.b)-n != (width*rows+7)/8 {
		return errBlock
	}
	packed := r.b[n:]
	if tail := width * rows % 8; tail != 0 && packed[len(packed)-1]>>tail != 0 {
		return errBlock
	}
	var pending, mask uint16
	mask = 1<<width - 1
	for row, pos, available := 0, 0, 0; row < rows; row++ {
		if available < width {
			pending |= uint16(packed[pos]) << available
			pos++
			available += 8
		}
		store(row, uint64(base)+uint64(pending&mask))
		pending >>= width
		available -= width
	}
	return nil
}

func TestCompactPairOffsets(t *testing.T) {
	for _, width := range []int{0, 1, 3, 5, 8} {
		words := make([]uint64, 17)
		for i := range words {
			words[i] = ^uint64(8) + uint64((i*21)&(1<<width-1))
		}
		if width > 0 {
			words[0], words[1] = ^uint64(8), ^uint64(8)+uint64(1<<width-1)
		}
		encoded := appendCompactPairOffsets(words, 64)
		want := make([]uint64, len(words))
		store := func(i int, v uint64) { want[i] = v }
		if err := readCompactPairOffsets(encoded, len(words), store); err != nil || !slices.Equal(words, want) {
			t.Fatalf("width %d: round trip failed: %v", width, err)
		}
		if readCompactPairOffsets(encoded[:len(encoded)-1], len(words), store) == nil ||
			readCompactPairOffsets(append(slices.Clone(encoded), 0), len(words), store) == nil {
			t.Fatalf("width %d: accepted a wrong payload length", width)
		}
	}
}
