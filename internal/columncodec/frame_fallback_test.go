package columncodec

import (
	"bytes"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func fallbackFixtures() (binary, decimal, noise []uint64) {
	rng := rand.New(rand.NewPCG(8279, 47))
	for i := range 512 {
		// Both sources contain words a few Float64 ULPs off the reference.
		binary = append(binary, widenedFloat32(20+math.Sin(float64(i)))+1)
		decimal = append(decimal, math.Float64bits(float64(11700+(i*17)%154)/1000)+uint64(i%3))
		noise = append(noise, rng.Uint64())
	}
	return
}

func TestAdaptiveFrameFallback(t *testing.T) {
	binary, decimal, noise := fallbackFixtures()
	for _, tc := range []struct {
		name     string
		words    []uint64
		strategy Strategy
		mode     mode
	}{
		{"promoted references", binary, Binary32Rows, binary32Rows},
		{"decimal corrections", decimal, TickRepairs, tickRepairs},
		{"wide words", noise, Auto, rawWords},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strategy := frameFallbackStrategy(tc.words, 3); strategy != tc.strategy {
				t.Fatalf("sample selected %v, want %v", strategy, tc.strategy)
			}
			c := Column{Kind: Float64, Words: tc.words}
			for _, o := range []Options{{Strategy: AdaptiveFrameTicks}, {Strategy: AdaptiveFrameTicks, Decimal: true, Places: 3}} {
				got := assertRoundTrip(t, c, o)
				if firstMode(got) != tc.mode {
					t.Fatalf("mode %d, want %d", firstMode(got), tc.mode)
				}
			}
			for _, special := range []uint64{1 << 63, math.Float64bits(math.Inf(-1)), 0x7ff8000000000042} {
				words := slices.Clone(tc.words)
				words[137] = special // outside all 16 sampled positions
				assertRoundTrip(t, Column{Kind: Float64, Words: words}, Options{Strategy: AdaptiveFrameTicks})
			}
		})
	}
}

func TestAdaptiveFrameFallbackPreservesFrameAndShortTiles(t *testing.T) {
	_, decimal, noise := fallbackFixtures()
	grid := make([]uint64, 512)
	for i := range grid {
		grid[i] = widenedFloat32(float64(i+13) / 10)
	}
	for _, words := range [][]uint64{grid, decimal[:16], noise[:63], noise} {
		c := Column{Kind: Float64, Words: words}
		o := Options{Strategy: FrameTicks}
		want := assertRoundTrip(t, c, o)
		o.Strategy = AdaptiveFrameTicks
		got := assertRoundTrip(t, c, o)
		if !bytes.Equal(got, want) {
			t.Fatalf("unexpected change to %d-row control", len(words))
		}
	}
	o := Options{Strategy: AdaptiveFrameTicks, TileRows: 128}
	mask := make([]byte, len(decimal)/8)
	for i := range mask {
		mask[i] = 0xbd
	}
	assertRoundTrip(t, Column{Kind: Float64, Words: decimal, Valid: mask}, o)
	if _, err := Encode(Column{Kind: Int64, Words: decimal}, o); err != ErrColumn {
		t.Fatalf("integer strategy returned %v", err)
	}
}

var benchFallbackResult Strategy

func BenchmarkFrameFallbackDecision(b *testing.B) {
	binary, decimal, noise := fallbackFixtures()
	for _, tc := range []struct {
		name  string
		words []uint64
	}{{"rows", binary}, {"repairs", decimal}, {"wide", noise}, {"short", noise[:16]}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchFallbackResult = frameFallbackStrategy(tc.words, 3)
			}
		})
	}
}
