package columncodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestMeanDivisiblePhases(t *testing.T) {
	// Every observed fractional phase reduces to 1/3 or 1/5. No row
	// individually proposes 15. A shared denominator must explain both.
	words := make([]uint64, 512)
	rng := rand.New(rand.NewPCG(113, 941))
	for i := range words {
		q := rng.IntN(80000) - 40000
		rem := []int{3, 5}[rng.IntN(2)]
		words[i] = math.Float64bits(float64(q*15+rem) / 1500)
	}
	if d := inferMeanCount(words, 100); d != 15 {
		t.Fatalf("inferred %d instead of 15", d)
	}
	if supportsMeanCount(words, 100, 700) {
		t.Fatal("unrelated count supported")
	}
	assertRoundTrip(t, Column{Kind: Float64, Words: words}, Options{Strategy: TickRepairs, Decimal: true, Places: 2, MeanSamples: InferMeanSamples})
}

func TestMeanSamplePhases(t *testing.T) {
	for _, n := range []int{128, 256, 512, 1024, 4096} {
		for phase := range 4 {
			words := make([]uint64, n)
			for i := range words {
				rem := 3
				if (i+phase)%4 == 0 {
					rem = 5
				}
				words[i] = math.Float64bits(float64((i-200)*15+rem) / 1500)
			}
			if d := inferMeanCount(words, 100); d != 15 {
				t.Fatalf("rows=%d phase=%d divisor=%d", n, phase, d)
			}
		}
	}
	// For every supported tile size, fitting and cost validation read
	// different rows. This includes partial tiles after skipping nulls.
	for n := 128; n <= maxTileRows; n++ {
		for i := range 16 {
			k := meanProbeRow(n, i)
			if k < i*n/16 || k >= (i+1)*n/16 || k < (i/2)*n/8+4 {
				t.Fatalf("overlapping sample rows=%d offset=%d", n, k)
			}
		}
	}
}

func TestMeanPublicCodec(t *testing.T) {
	rng := rand.New(rand.NewPCG(501, 311))
	words := make([]uint64, 1203)
	valid := make([]byte, (len(words)+7)/8)
	for i := range words {
		q := rng.IntN(100001) - 50000
		words[i] = math.Float64bits(float64(q)/15000) + uint64(int64(rng.IntN(7))-3)
		if i%37 != 0 {
			valid[i/8] |= 1 << (i % 8)
		}
	}
	words[45] = 1 << 63 // the sign of zero is part of the value
	words[47] = math.Float64bits(math.Pi)
	words[49] = 1                   // smallest positive subnormal
	words[690] = 0x7ff8000000000123 // a later tile must fall back independently
	words[693] = math.Float64bits(math.Inf(-1))
	c := Column{Kind: Float64, Words: words, Valid: valid}
	base := Options{Strategy: TickRepairs, Decimal: true, Places: 3, TileRows: 512}
	original := assertRoundTrip(t, c, base)
	for _, count := range []int{InferMeanSamples, 15} {
		o := base
		o.MeanSamples = count
		data := assertRoundTrip(t, c, o)
		if bytes.Equal(original, data) {
			t.Fatalf("count %d never selected the new representation", count)
		}
		r := reader{data: data[len(magic)+2:]}
		r.count(MaxRows)
		r.count(maxTileRows)
		r.take(len(valid))
		if mode(r.byte()) != tickRepairs || r.byte() != explicitRepairScale {
			t.Fatal("first tile did not use an explicit multiplier")
		}
		m := r.uvarint()
		if m != 15000 {
			t.Fatalf("unexpected multiplier %d", m)
		}
		// A different encoder or a future query can decode with no options.
		got, err := Decode(slices.Clone(data))
		if err != nil || got.Words[45] != 1<<63 || got.Words[690] != words[690] {
			t.Fatal("reopened exceptional words", err)
		}
	}
	for _, count := range []int{1, 7} {
		o := base
		o.MeanSamples = count
		if got := assertRoundTrip(t, c, o); !bytes.Equal(got, original) {
			t.Fatalf("fallback for count %d changed ordinary decimal encoding", count)
		}
	}
	base.Places = 15
	o := base
	o.MeanSamples = math.MaxInt
	if !bytes.Equal(assertRoundTrip(t, c, o), assertRoundTrip(t, c, base)) {
		t.Fatal("multiplier overflow changed the decimal fallback")
	}
}

func TestMeanInferenceWorkspace(t *testing.T) {
	words := make([]uint64, 512)
	for i := range words {
		words[i] = math.Float64bits(float64((i*31)%997) / 1500)
	}
	var m uint64
	allocs := testing.AllocsPerRun(40, func() { m = meanMultiplier(words, 2, InferMeanSamples) })
	if allocs != 0 || m == 0 {
		t.Fatalf("steady-state inference: multiplier=%d allocations=%.1f", m, allocs)
	}
}

func TestMeanDescriptorAndBounds(t *testing.T) {
	col := appendColumnHeader(nil, Float64, 8, 512, nil)
	frame := func(header []byte) []byte {
		dst := append(bytes.Clone(col), byte(tickRepairs))
		dst = append(dst, header...)
		dst = binary.LittleEndian.AppendUint64(append(dst, byte(constant)), 19)
		return append(dst, sparseTickRepairs, 0)
	}
	decimal := frame([]byte{3})
	if got, err := Decode(decimal); err != nil || got.Words[0] != math.Float64bits(19.0/1000) {
		t.Fatal("decimal tick repair header", err)
	}
	for _, m := range []uint64{1, 60_000, maxMeanMultiplier} {
		data := frame(binary.AppendUvarint([]byte{explicitRepairScale}, m))
		if got, err := Decode(data); err != nil || got.Words[0] != math.Float64bits(19.0/float64(m)) {
			t.Fatalf("valid multiplier %d: %v", m, err)
		}
		for end := range len(data) {
			if _, err := Decode(data[:end]); !errors.Is(err, ErrFormat) {
				t.Fatalf("accepted truncated payload %d/%d", end, len(data))
			}
		}
	}
	for _, m := range []uint64{0, maxMeanMultiplier + 1, math.MaxUint64} {
		if _, err := Decode(frame(binary.AppendUvarint([]byte{explicitRepairScale}, m))); !errors.Is(err, ErrFormat) {
			t.Fatalf("accepted invalid multiplier %d", m)
		}
	}
	overflow := append([]byte{explicitRepairScale}, bytes.Repeat([]byte{0xff}, 11)...)
	if _, err := Decode(frame(overflow)); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted overflowing multiplier")
	}
	input := Column{Kind: Float64, Words: make([]uint64, 16)}
	for _, opt := range []Options{{MeanSamples: 15}, {Strategy: TickRepairs, MeanSamples: 15}, {Strategy: TickRepairs, Decimal: true, MeanSamples: -2}} {
		prefix := []byte{9, 7}
		if b, err := new(Encoder).Append(prefix, input, opt); !errors.Is(err, ErrColumn) || !bytes.Equal(b, prefix) {
			t.Fatal("invalid option accepted or changed prefix")
		}
	}
	if _, err := Encode(Column{Kind: Int64, Words: input.Words}, Options{Strategy: TickRepairs, Decimal: true, MeanSamples: 15}); !errors.Is(err, ErrColumn) {
		t.Fatal("accepted a mean setting on integer input")
	}
}
