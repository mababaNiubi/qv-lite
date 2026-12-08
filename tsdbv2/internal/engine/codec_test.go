package engine

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func TestTimeBlockRoundTrip(t *testing.T) {
	base := int64(1_700_000_000_000_000_000)
	cases := [][]int64{
		{base},
		{base, base + 1_000_000, base + 2_000_000, base + 3_000_000}, // constant delta
		{base + 300, base + 200, base + 100},                         // negative delta
		{base, base, base},                                           // zero delta
		{base, base + 1, base + 3, base + 7, base + 15},              // irregular
		{-9_000_000_000_000_000_000, -8_999_999_999_999_999_999, 0, 1 << 62},
	}
	for _, ts := range cases {
		for _, b := range []int64{0, ts[0], ts[0] - 7} {
			enc := disk.AppendTimeBlock(nil, ts, b)
			got, rest, err := disk.DecodeTimeBlock(enc, b, len(ts), nil)
			if err != nil || len(rest) != 0 || !slices.Equal(got, ts) {
				t.Errorf("base %d: got %v rest %d err %v, want %v", b, got, len(rest), err, ts)
			}
		}
	}
	// Random increasing sequences with nanosecond-scale timestamps.
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 3000; i++ {
		ts := make([]int64, 1+rng.IntN(64))
		ts[0] = rng.Int64N(1 << 62)
		for k := 1; k < len(ts); k++ {
			ts[k] = ts[k-1] + rng.Int64N(1<<40)
		}
		b := ts[0] - int64(rng.IntN(1<<40))
		got, rest, err := disk.DecodeTimeBlock(disk.AppendTimeBlock(nil, ts, b), b, len(ts), nil)
		if err != nil || len(rest) != 0 || !slices.Equal(got, ts) {
			t.Fatalf("fuzz %d: err %v rest %d equal %v", i, err, len(rest), slices.Equal(got, ts))
		}
	}
}

func TestTimeBlockRejectsMismatchedRunLength(t *testing.T) {
	for _, ts := range [][]int64{{1}, {1, 3, 5}, {1, 2, 5}} {
		got, _, err := disk.DecodeTimeBlock(disk.AppendTimeBlock(nil, ts, 0), 0, len(ts)+1, nil)
		if err != errCorrupt || len(got) != 0 {
			t.Fatalf("expanded %v with mismatched directory row count: %v, %v", ts, got, err)
		}
	}
}

func TestFloatBlockRoundTrip(t *testing.T) {
	cases := [][]float64{
		{0, 1, -1, 1 << 52},
		{0.01, 12.34, -56.78},
		{0.1234567, -0.0000001},
		{math.Pi, math.E, math.Sqrt2},           // not decimal: raw form
		{math.NaN(), math.Inf(1), math.Inf(-1)}, // raw form
		{math.Copysign(0, -1)},                  // negative zero must keep its sign
		{1e-300, 1e300, -1e-320},
		{float64(1 << 53), 0.5},
	}
	rng := rand.New(rand.NewPCG(3, 4))
	for i := 0; i < 3000; i++ {
		val := make([]float64, 1+rng.IntN(200))
		for k := range val {
			switch rng.IntN(4) {
			case 0:
				val[k] = float64(rng.Int64N(100000)) * 0.01
			case 1:
				val[k] = rng.Float64() * 1000
			case 2:
				val[k] = float64(rng.Int64N(1 << 40))
			case 3:
				val[k] = float64(rng.Int64N(2001)-1000) * 0.001
			}
		}
		cases = append(cases, val)
	}
	for i, val := range cases {
		enc := appendFloatBlock(nil, val)
		got, rest, err := decodeFloatBlock(enc, len(val), nil)
		if err != nil || len(rest) != 0 || len(got) != len(val) {
			t.Errorf("case %d: err %v rest %d len %d/%d", i, err, len(rest), len(got), len(val))
			continue
		}
		for k := range val {
			if math.Float64bits(got[k]) != math.Float64bits(val[k]) {
				t.Errorf("case %d row %d: got %x want %x (%v / %v)", i, k, math.Float64bits(got[k]), math.Float64bits(val[k]), got[k], val[k])
				break
			}
		}
	}
}

type testRun struct {
	sid uint32
	TS  []int64
	val []float64
}

func TestRowGroupRoundTrip(t *testing.T) {
	// 500 series, 1 to 20 rows each. Every second series is polled at the
	// same instants, so half of the time vectors should be stored once.
	base := int64(1_700_000_000_000_000_000)
	var runs []testRun
	// build packs 500 series into one row group and returns its bytes.
	build := func(shiftAll bool) []byte {
		g := qvp.NewGroup()
		var buf []byte
		rng := rand.New(rand.NewPCG(5, 6))
		for i := 0; i < 500; i++ {
			n := 1 + rng.IntN(20)
			ts := make([]int64, n)
			for k := range ts {
				ts[k] = base + int64(k)*int64(time.Second)
			}
			if shiftAll || i%2 == 0 {
				for k := range ts {
					ts[k] += int64(i) * int64(time.Millisecond)
				}
			}
			val := make([]float64, n)
			for k := range val {
				// Exactly representable decimals, as a JSON-parsed value
				// or a value rounded to the table precision would be.
				val[k] = float64(i*20+k) / 100
			}
			if err := g.AddFloats(uint32(i), ts, val); err != nil {
				t.Fatal(err)
			}
			if !shiftAll {
				runs = append(runs, testRun{uint32(i), ts, val})
			}
		}
		g.AppendTo(&buf)
		return buf
	}
	raw := build(false)
	totalRows := 0
	for _, r := range runs {
		totalRows += len(r.TS)
	}
	t.Logf("500 series, %d rows: %d bytes encoded, %.2f B/row before zstd", totalRows, len(raw), float64(len(raw))/float64(totalRows))

	var got []testRun
	var s qvp.Scratch
	visit := func(sid uint32, ts []int64, val []float64) {
		got = append(got, testRun{sid, slices.Clone(ts), slices.Clone(val)})
	}
	if err := qvp.DecodeFloats(raw, false, 0, visit, &s); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got) != len(runs) {
		t.Fatalf("got %d runs, want %d", len(got), len(runs))
	}
	for i := range runs {
		if got[i].sid != runs[i].sid || !slices.Equal(got[i].TS, runs[i].TS) || !slices.Equal(got[i].val, runs[i].val) {
			t.Fatalf("run %d differs", i)
		}
	}

	distinct := build(true)
	t.Logf("same series, all instants distinct: %d bytes (sharing saved %.0f%%)", len(distinct), 100*float64(len(distinct)-len(raw))/float64(len(distinct)))

	// Filtered read returns exactly the requested series.
	for _, sid := range []uint32{0, 7, 250, 499} {
		got = nil
		if err := qvp.DecodeFloats(raw, true, sid, visit, &s); err != nil {
			t.Fatalf("filter %d: %v", sid, err)
		}
		if len(got) != 1 || got[0].sid != sid || !slices.Equal(got[0].TS, runs[sid].TS) {
			t.Errorf("filter %d returned %d runs", sid, len(got))
		}
	}

	// Every truncation must be reported, never panic or return wrong rows.
	for l := 0; l < len(raw); l++ {
		n := 0
		err := qvp.DecodeFloats(raw[:l], false, 0, func(uint32, []int64, []float64) { n++ }, &s)
		if err == nil {
			t.Fatalf("prefix of %d bytes decoded without error (%d runs)", l, n)
		}
	}
}

// TestFloatCodecNeedsExactDecimals documents the precondition of the scaled
// codec: a value computed as x*0.01 is not an exact decimal in binary and
// falls back to 8 bytes per value, while the same value rounded to two
// decimals (or parsed from text) is stored as a scaled integer.
func TestFloatCodecNeedsExactDecimals(t *testing.T) {
	n := 4096
	computed := make([]float64, n)
	rounded := make([]float64, n)
	for i := range computed {
		computed[i] = float64(i+1) * 0.01
		rounded[i] = math.Round(float64(i+1)*100) / 100
	}
	rawLen := len(appendFloatBlock(nil, computed))
	scaledLen := len(appendFloatBlock(nil, rounded))
	t.Logf("x*0.01 values: %.2f B/value; rounded to 2 decimals: %.3f B/value", float64(rawLen)/float64(n), float64(scaledLen)/float64(n))
	if codec := appendFloatBlock(nil, computed)[0]; codec != floatRaw {
		t.Errorf("computed values: codec %d, want raw %d", codec, floatRaw)
	}
	if codec := appendFloatBlock(nil, rounded)[0]; codec != floatScaled {
		t.Errorf("rounded values: codec %d, want scaled %d", codec, floatScaled)
	}
	for i, v := range rounded {
		got, _, err := decodeFloatBlock(appendFloatBlock(nil, []float64{v}), 1, nil)
		if err != nil || got[0] != v {
			t.Fatalf("row %d: got %v want %v (err %v)", i, got, v, err)
		}
	}
}
