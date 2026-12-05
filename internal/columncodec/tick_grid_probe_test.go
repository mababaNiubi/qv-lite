//go:build qv_tick_grid_probe

package columncodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func TestTickGridReducedDescriptor(t *testing.T) {
	SetTickGridProbe(true)
	SetTickGridReduction(true)
	t.Cleanup(func() { SetTickGridProbe(false); SetTickGridReduction(false) })
	const places = 2
	words := make([]uint64, 512)
	for i := range words {
		q := (i*73)%137 - 68
		words[i] = math.Float64bits(float64(q) / 30)
	}
	// Preserve a rare reading between the common grid points.
	words[25] = math.Float64bits(11.0 / 300)
	opts := Options{Strategy: TickRepairs, Decimal: true, Places: places, TileRows: 512}
	data := assertRoundTrip(t, Column{Kind: Float64, Words: words}, opts)
	var usage TickGridUsage
	if err := usage.Inspect(data); err != nil || usage.ReducedGroups != 1 {
		t.Fatalf("reduced reference did not reach disk: %v, reduced=%d", err, usage.ReducedGroups)
	}
	r := reader{data: data[len(magic)+2:]}
	r.count(MaxRows)
	r.count(maxTileRows)
	if mode(r.byte()) != tickRepairs || r.byte() != 0xc0|places || r.byte() != 3 || r.data[0] != 10 {
		t.Fatal("expected scale 100 * 3 / 10")
	}
	offset := len(data) - len(r.data)
	for _, g := range []uint64{0, 1, 7, 301, 1 << 60} {
		bad := binary.AppendUvarint(bytes.Clone(data[:offset]), g)
		bad = append(bad, data[offset+1:]...)
		if _, err := Decode(bad); !errors.Is(err, ErrFormat) {
			t.Fatalf("accepted invalid reduction %d", g)
		}
	}
	bad := append(bytes.Clone(data[:offset]), 0x80)
	if _, err := Decode(bad); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted truncated reduction")
	}
}

func TestTickGridReadback(t *testing.T) {
	opts := Options{Strategy: TickRepairs, Decimal: true, Places: 2, TileRows: 512}
	for _, d := range []uint8{3, 7, 17, 31} {
		words := make([]uint64, 512)
		for i := range words {
			// Cross zero, vary the increment and exercise the no-repair case.
			q := i*19 + i%5 - 1400
			words[i] = math.Float64bits(float64(q) / float64(100*int(d)))
		}
		SetTickGridProbe(true)
		t.Cleanup(func() { SetTickGridProbe(false) })
		if got := chooseTickDivisor(words, 100); got != d {
			t.Fatalf("divisor %d inferred %d", d, got)
		}
		data := assertRoundTrip(t, Column{Kind: Float64, Words: words}, opts)
		var usage TickGridUsage
		if err := usage.Inspect(data); err != nil || usage.Divisors[d] != 1 {
			t.Fatalf("divisor %d was not decoded: %+v, %v", d, usage, err)
		}
		if d != 7 {
			continue
		}
		for end := range len(data) {
			if _, err := Decode(data[:end]); !errors.Is(err, ErrFormat) {
				t.Fatalf("accepted truncated payload at %d/%d", end, len(data))
			}
		}
		r := reader{data: data[len(magic)+2:]}
		r.count(MaxRows)
		r.count(maxTileRows)
		if mode(r.byte()) != tickRepairs || r.byte() != opts.Places|0x80 {
			t.Fatal("expected an extended scale descriptor")
		}
		offset := len(data) - len(r.data)
		for _, malformed := range []struct{ places, divisor byte }{
			{0x80 | 20, 7}, {0x82, 0}, {0x82, 1}, {0x82, 33}, {0x82, 255},
		} {
			bad := bytes.Clone(data)
			bad[offset-1], bad[offset] = malformed.places, malformed.divisor
			if _, err := Decode(bad); !errors.Is(err, ErrFormat) {
				t.Fatal("accepted invalid scale descriptor", malformed)
			}
		}
		// Leave an arbitrary point off the proposed grid, preserve signed
		// zero, and then force late rejection with a non-finite value.
		words[19], words[20] = math.Float64bits(math.Pi), 1<<63
		valid := bytes.Repeat([]byte{0xff}, len(words)/8)
		valid[6] &^= 4
		col := Column{Kind: Float64, Words: words, Valid: valid}
		data = assertRoundTrip(t, col, opts)
		usage = TickGridUsage{}
		if err := usage.Inspect(data); err != nil || usage.Rows != 511 {
			t.Fatalf("finite repairs or null position skipped: %+v, %v", usage, err)
		}
		for _, special := range []uint64{0x7ff8000000000123, math.Float64bits(math.Inf(-1)), math.Float64bits(0x1p62)} {
			words[73] = special
			withProbe := assertRoundTrip(t, col, opts)
			SetTickGridProbe(false)
			baseline := assertRoundTrip(t, col, opts)
			if !bytes.Equal(withProbe, baseline) {
				t.Fatal("a rejected group changed its previous representation")
			}
			SetTickGridProbe(true)
		}
	}
}
