package tsdbv2

import "testing"

// Sources arrive newest first. Late writes can put their ranges anywhere
// in time, including exactly on another source's endpoints.
func TestQueryMergeSourcePriority(t *testing.T) {
	for _, shape := range []string{"separate", "touching", "interleaved", "identical"} {
		t.Run(shape, func(t *testing.T) {
			sources := queryMergeFixture(shape, 17, 31)
			values := make(map[int64]float64)
			for i := len(sources) - 1; i >= 0; i-- {
				for _, s := range sources[i] {
					values[s.Tms] = s.V
				}
			}
			got := mergeSamples(sources)
			if len(got) != len(values) {
				t.Fatalf("got %d rows, want %d", len(got), len(values))
			}
			for i, s := range got {
				want, ok := values[s.Tms]
				if !ok || s.V != want || (i > 0 && got[i-1].Tms >= s.Tms) {
					t.Fatalf("row %d: got %+v, expected value %g", i, s, want)
				}
			}
		})
	}
}

func queryMergeFixture(shape string, count, width int) [][]Sample {
	sources := make([][]Sample, count)
	for i := range sources {
		source := make([]Sample, width)
		for j := range source {
			timestamp := (count-i-1)*width + j
			switch shape {
			case "touching":
				timestamp = (count-i-1)*(width-1) + j
			case "interleaved":
				timestamp = j*(count/2+1) + i%(count/2+1)
			case "identical":
				timestamp = j
			}
			source[j] = Sample{Tms: int64(timestamp), V: float64(i)}
		}
		sources[i] = source
	}
	return sources
}

func BenchmarkQueryMergeRanges(b *testing.B) {
	for _, shape := range []string{"separate", "touching", "interleaved"} {
		b.Run(shape, func(b *testing.B) {
			sources := queryMergeFixture(shape, 64, 2048)
			b.ReportAllocs()
			for b.Loop() {
				rows := mergeSamples(sources)
				if len(rows) == 0 {
					b.Fatal("empty merge")
				}
			}
		})
	}
}
