package columncodec

import (
	"bytes"
	"math"
	"slices"
	"testing"
)

func TestFrameTicksDecimalHintPreservesWidenedFloat32(t *testing.T) {
	words := make([]uint64, 512)
	for i := range words {
		// Like a single-precision wind sensor, including negative and exact grid readings.
		words[i] = widenedFloat32(float64((i*37)%209-104) / 10)
	}
	col := Column{Kind: Float64, Words: words}
	inferred := assertRoundTrip(t, col, Options{Strategy: FrameTicks})
	hint := Options{Strategy: FrameTicks, Decimal: true, Places: 1}
	hinted := assertRoundTrip(t, col, hint)
	if firstMode(inferred) != binary32Decimal || !bytes.Equal(hinted, inferred) {
		t.Fatalf("decimal hint changed the widened mode from %d to %d", firstMode(inferred), firstMode(hinted))
	}
	for _, exception := range []uint64{words[137] + 1, 1 << 63, 0x7ff8000000000123, math.Float64bits(math.Inf(1))} {
		mixed := slices.Clone(words)
		mixed[137] = exception
		if got := assertRoundTrip(t, Column{Kind: Float64, Words: mixed}, hint); firstMode(got) == binary32Decimal {
			t.Fatalf("accepted off-grid Float64 word %016x at row 137", exception)
		}
	}
}
