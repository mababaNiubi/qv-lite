package columncodec

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"testing"
)

func decimalWords(ticks []int64, scale float64) []uint64 {
	words := make([]uint64, len(ticks))
	for i, tick := range ticks {
		words[i] = math.Float64bits(float64(tick) / scale)
	}
	return words
}

func TestFrameTickLayouts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		layout byte
		ticks  []int64
	}{
		{"negative stride", frameStride, []int64{3, -2, -7, -12}},
		{"two points", frameStride, []int64{-151, 226}},
		{"unit increases", frameUpBits, []int64{-3, -2, -2, -1, 0, 0, 1, 1, 1, 2}},
		{"unit decreases", frameDownBits, []int64{2, 2, 2, 1, 1, 0, -1, -1, -2, -3}},
		{"signed byte limits", frameDelta8, []int64{-7, 120, -8, 11}},
		{"unsigned byte limits", frameOffset8, []int64{-125, 130, 33, -18}},
		{"unsigned word limits", frameOffset16, []int64{-2000, 63535, 20000, 17}},
		{"zero base", frameOffset16, []int64{112, 65535, 88, 333}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := Column{Kind: Float64, Words: decimalWords(tc.ticks, 100)}
			opts := Options{Strategy: FrameTicks, Decimal: true, Places: 2}
			encoded := assertRoundTrip(t, col, opts)
			header := appendColumnHeader(nil, Float64, len(tc.ticks), defaultTileRows, nil)
			layout := tc.layout
			if layout != frameOffset8 && layout != frameOffset16 {
				layout |= frameNarrowBase
			}
			if !bytes.HasPrefix(encoded, append(header, byte(frameTicks), 2, layout)) {
				t.Fatalf("wrong tile layout: %x", encoded)
			}
			for end := len(header); end < len(encoded); end++ {
				if _, err := DecodeRows(encoded[:end], len(tc.ticks)); !errors.Is(err, ErrFormat) {
					t.Fatalf("accepted truncation at %d: %v", end, err)
				}
			}
		})
	}
}

func TestFrameTicksVerifyUnsampledRows(t *testing.T) {
	words := make([]uint64, 512)
	for i := range words {
		words[i] = math.Float64bits(float64(i+101) / 100)
	}
	for _, o := range []Options{{Strategy: FrameTicks}, {Strategy: FrameTicks, Decimal: true, Places: 2}} {
		if data := assertRoundTrip(t, Column{Kind: Float64, Words: words}, o); firstMode(data) != frameTicks {
			t.Fatal("missed exact decimal stride")
		}
		for _, special := range []uint64{1 << 63, 1, 0x7ff0000000000042, 0x7ff0000000000000, 0xfff0000000000000,
			math.Float64bits(math.MaxFloat64), words[137] + 1} {
			mixed := slices.Clone(words)
			mixed[137] = special
			data := assertRoundTrip(t, Column{Kind: Float64, Words: mixed}, o)
			if firstMode(data) == frameTicks {
				t.Fatalf("off-grid word %016x encoded as decimal ticks", special)
			}
		}
	}
	for i := range words {
		words[i] = widenedFloat32(float64(i+101) / 10)
	}
	o := Options{Strategy: FrameTicks}
	if data := assertRoundTrip(t, Column{Kind: Float64, Words: words}, o); firstMode(data) != binary32Decimal {
		t.Fatal("missed widened binary32 decimal")
	}
	words[137]++
	if data := assertRoundTrip(t, Column{Kind: Float64, Words: words}, o); firstMode(data) == binary32Decimal {
		t.Fatal("binary32 candidate did not check an unsampled row")
	}
}

func TestFrameTickBaseAlignment(t *testing.T) {
	opts := Options{Strategy: FrameTicks, Decimal: true, Places: 2}
	header := appendColumnHeader(nil, Float64, 4, defaultTileRows, nil)
	for _, first := range []int64{math.MinInt16 - 1, math.MinInt16, -63, 0, 100, math.MaxInt16, math.MaxInt16 + 1} {
		for _, ticks := range [][]int64{{first, first, first, first}, {first, first + 1, first + 1, first + 2}} {
			raw := assertRoundTrip(t, Column{Kind: Float64, Words: decimalWords(ticks, 100)}, opts)
			if first >= math.MinInt16 && first <= math.MaxInt16 {
				body := raw[len(header):]
				if len(body) != 6 || body[0] != byte(frameTicks) || body[2] != 0x80|frameUpBits ||
					body[3] != byte(first) || body[4] != byte(first>>8) {
					t.Fatalf("unexpected narrow base for %d: %x", first, body)
				}
			}
		}
	}
	// An archived v4 column used a signed varint for the same base.
	raw := append(header, byte(frameTicks), 2, frameUpBits, 0xc8, 0x01, 0x05)
	got, err := DecodeRows(raw, 4)
	if err != nil || !slices.Equal(got.Words, decimalWords([]int64{100, 101, 101, 102}, 100)) {
		t.Fatalf("old frame bitmap: %v, %v", got.Words, err)
	}
}

func TestFrameTickTileBoundaries(t *testing.T) {
	const n = maxTileRows + 9
	words := make([]uint64, n)
	mask := make([]byte, (n+7)/8)
	for i := range words {
		words[i] = math.Float64bits(float64(i/2-100) / 100)
		if i%7 != 0 {
			mask[i/8] |= 1 << (i % 8)
		}
	}
	for _, size := range []int{1, 2, 7, 9, defaultTileRows, maxTileRows} {
		o := Options{Strategy: FrameTicks, TileRows: size, Decimal: true, Places: 2}
		assertRoundTrip(t, Column{Kind: Float64, Words: words, Valid: mask}, o)
	}
	opts := Options{Strategy: FrameTicks}
	for _, pair := range [][]int64{{-1 << 59, 1 << 59, -1 << 59, 0}, {0, 65536, 2, 1}} {
		assertRoundTrip(t, Column{Kind: Float64, Words: decimalWords(pair, 1)}, opts)
	}
}

func TestRegularFrameStepChanges(t *testing.T) {
	opts := Options{Strategy: FrameTicks, Decimal: true, Places: 1}
	const count = 66
	header := appendColumnHeader(nil, Float64, count, defaultTileRows, nil)
	for _, dir := range []int64{1, -1} {
		ticks := make([]int64, count)
		for i := range ticks {
			ticks[i] = -35 + dir*int64((i+2)/5)
		}
		layout := framePeriodicUp
		if dir < 0 {
			layout = framePeriodicDown
		}
		check := func(expectPeriodic bool) {
			t.Helper()
			data := assertRoundTrip(t, Column{Kind: Float64, Words: decimalWords(ticks, 10)}, opts)
			body := data[len(header):]
			isPeriodic := len(body) == 7 && body[0] == byte(frameTicks) && body[2] == layout|frameNarrowBase
			if isPeriodic != expectPeriodic || (isPeriodic && (body[5] != 3 || body[6] != 5)) {
				t.Fatalf("unexpected step schedule: %x", body)
			}
		}
		check(true)
		ticks[63], ticks[64], ticks[65] = ticks[62], ticks[62], ticks[62]
		check(false) // an expected change at the end is missing
	}
}

func TestFrameTickInvalidFields(t *testing.T) {
	for _, tc := range []struct {
		kind Kind
		rows int
		body []byte
	}{
		{Int64, 2, []byte{0, frameStride, 0, 2}},
		{Float64, 1, []byte{0, frameStride, 0, 2}},
		{Float64, 2, []byte{20, frameStride, 0, 2}},
		{Float64, 2, []byte{0, 255, 0}},
		{Float64, 3, []byte{0, frameUpBits, 0, 0x80}},
		{Float64, 4, []byte{0, frameDownBits, 0x80}},
		{Float64, 4, []byte{0, frameUpBits | frameNarrowBase, 0}},
		{Float64, 4, []byte{0, frameOffset8 | frameNarrowBase, 0, 0, 0, 0, 0, 0}},
		{Float64, 4, []byte{0, framePeriodicUp, 0, 0, 1}},
		{Float64, 4, []byte{0, framePeriodicDown, 0, 1, 0}},
		{Float64, 4, []byte{0, framePeriodicUp, 0, 3, 2}},
	} {
		data := appendColumnHeader(nil, tc.kind, tc.rows, defaultTileRows, nil)
		data = append(data, byte(frameTicks))
		if _, err := Decode(append(data, tc.body...)); !errors.Is(err, ErrFormat) {
			t.Fatalf("accepted kind %d rows %d body %x: %v", tc.kind, tc.rows, tc.body, err)
		}
	}
}
