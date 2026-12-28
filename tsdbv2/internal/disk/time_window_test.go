package disk

import (
	"math"
	"slices"
	"testing"
)

func TestTimeWindow(t *testing.T) {
	for _, ts := range [][]int64{{1}, {2, 2, 2}, {-7, -4, -1, 2, 5}, {1, 3, 7, 8}, {math.MinInt64, math.MaxInt64}, {math.MaxInt64 - 4, math.MaxInt64 - 2, math.MaxInt64}} {
		raw := AppendTimeBlock(nil, ts, 17)
		bounds := append([]int64{math.MinInt64, -6, -5, 0, 4, 6, math.MaxInt64}, ts...)
		for _, a := range bounds {
			for _, b := range bounds {
				for _, last := range []bool{false, true} {
					var want []int64
					index := -1
					for i, x := range ts {
						if x >= a && x <= b {
							if last {
								want = want[:0]
							}
							if len(want) == 0 {
								index = i
							}
							want = append(want, x)
						}
					}
					lo, got, err := DecodeTimeWindow(raw, 17, len(ts), nil, a, b, last)
					if err != nil || !slices.Equal(want, got) || len(got) > 0 && lo != index {
						t.Fatalf("%v [%d,%d] last=%t got %v offset %d err %v want %v at %d", ts, a, b, last, got, lo, err, want, index)
					}
				}
			}
		}
		for _, bad := range [][]byte{raw[:len(raw)-1], append(slices.Clone(raw), 0)} {
			if _, _, err := DecodeTimeWindow(bad, 17, len(ts), nil, 2, 1, false); err == nil {
				t.Fatal("accepted corrupt time")
			}
		}
	}
}
