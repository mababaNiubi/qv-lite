package qvp

import (
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// TestRowGroupSharesTimeVectors measures what sharing is worth when every
// series of a group is polled at the same instants, and shows its limit: a
// vector is shared only when it is identical, so one missing sample makes a
// series' vector distinct again.
func TestRowGroupSharesTimeVectors(t *testing.T) {
	const series, rows = 400, 10
	base := int64(1_700_000_000_000_000_000)
	type groupSize struct{ bytes, vectors, valueBytes int }
	size := func(mode string) groupSize {
		g := NewGroup(columncodec.Float64, columncodec.Options{})
		var buf []byte
		for i := 0; i < series; i++ {
			ts := make([]int64, rows)
			for k := range ts {
				ts[k] = base + int64(k)*int64(time.Second)
			}
			switch mode {
			case "distinct":
				for k := range ts {
					ts[k] += int64(i) * int64(time.Millisecond)
				}
			case "one-gap":
				// Every tenth series missed one sample.
				if i%10 == 0 {
					for k := 5; k < rows; k++ {
						ts[k] += int64(time.Second)
					}
				}
			}
			val := make([]float64, rows)
			for k := range val {
				val[k] = float64(i*rows+k) / 100
			}
			if err := g.AddFloats(uint32(i), ts, val); err != nil {
				t.Fatal(err)
			}
		}
		stored := groupSize{valueBytes: len(g.vals)}
		for _, bucket := range g.vecIndex {
			stored.vectors += len(bucket)
		}
		g.AppendTo(&buf)
		stored.bytes = len(buf)
		return stored
	}
	same, distinct, gap := size("same"), size("distinct"), size("one-gap")
	perRow := func(n int) float64 { return float64(n) / float64(series*rows) }
	t.Logf("400 series x 10 rows: identical instants %.2f B/row, all distinct %.2f B/row, every 10th series missing one sample %.2f B/row",
		perRow(same.bytes), perRow(distinct.bytes), perRow(gap.bytes))
	if same.vectors != 1 || gap.vectors != 2 || distinct.vectors != series {
		t.Errorf("stored timestamp vectors: identical %d, one gap %d, distinct %d", same.vectors, gap.vectors, distinct.vectors)
	}
	if same.valueBytes != distinct.valueBytes || same.valueBytes != gap.valueBytes {
		t.Fatal("timestamp sharing changed the value payload sizes")
	}
	// Compare the metadata and timestamps independently of the value codec.
	if (same.bytes-same.valueBytes)*10 > (distinct.bytes-distinct.valueBytes)*6 {
		t.Error("sharing saved less than 40% of the group outside the value column")
	}
	if gap.bytes <= same.bytes || gap.bytes >= distinct.bytes {
		t.Errorf("one-gap %d bytes should sit between identical %d and distinct %d", gap.bytes, same.bytes, distinct.bytes)
	}
}
