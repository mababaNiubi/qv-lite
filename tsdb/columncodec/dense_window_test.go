package columncodec

import (
	"errors"
	"math"
	"slices"
	"testing"
)

func TestDenseWindowBoundaries(t *testing.T) {
	const n = 1027
	dst := make([]uint64, n)
	for _, strategy := range []Strategy{Raw, FrameTicks, RepairFrameTicks, Auto} {
		words := make([]uint64, n)
		for i := range words {
			words[i] = math.Float64bits(float64(i%73) / 100)
			if strategy == RepairFrameTicks {
				words[i] += uint64(i % 3)
			}
		}
		data, err := Encode(Column{Kind: Float64, Words: words}, Options{Strategy: strategy})
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range [][2]int{{0, 0}, {0, 1}, {1, 3}, {511, 514}, {512, 512}, {512, 1024}, {n - 1, n}, {n, n}} {
			lo, hi := w[0], w[1]
			for i := range dst {
				dst[i] = ^words[i]
			}
			if err := DecodeDenseWindow(data, Float64, dst, lo, hi); err != nil || !slices.Equal(dst[lo:hi], words[lo:hi]) {
				t.Fatalf("strategy %v window %v: %v", strategy, w, err)
			}
		}
		for _, w := range [][2]int{{-1, 0}, {1, 0}, {0, n + 1}} {
			if !errors.Is(DecodeDenseWindow(data, Float64, dst, w[0], w[1]), ErrFormat) {
				t.Fatal("invalid bounds", w)
			}
		}
		for _, bad := range [][]byte{data[:len(data)-1], append(slices.Clone(data), 0)} {
			if !errors.Is(DecodeDenseWindow(bad, Float64, dst, 0, 1), ErrFormat) {
				t.Fatal("accepted damage outside window")
			}
		}
	}
	// A raw boolean outside the requested interval must still be validated.
	b, err := Encode(Column{Kind: Bool, Words: []uint64{1, 0}}, Options{Strategy: Raw})
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] = 1
	if !errors.Is(DecodeDenseWindow(b, Bool, dst[:2], 0, 1), ErrFormat) {
		t.Fatal("accepted invalid bool")
	}
}
