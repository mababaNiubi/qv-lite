package tsdbv2

import "testing"

func TestShortSeriesBufferAllocations(t *testing.T) {
	const n = 4096
	tags := make([]series, n)
	for i := range tags {
		tags[i].id = uint32(i) * 100003 // sparse IDs must cost as little as dense IDs
	}
	allocs := testing.AllocsPerRun(3, func() {
		m := newMemtable()
		for i := range tags {
			b := m.buffer(&tags[i], false)
			for ts := range 4 {
				b.wrows = append(b.wrows, row{int64(ts), float64(i)})
			}
		}
		for i := range tags {
			rows := m.bufs[tags[i].id].wrows
			if len(rows) != 4 || rows[0].val != float64(i) || rows[3] != (row{3, float64(i)}) {
				t.Fatalf("series %d shares or lost its initial rows: %v", i, rows)
			}
		}
	})
	if allocs > n/4 {
		t.Fatalf("allocating four rows for %d series used %.0f allocations", n, allocs)
	}
}
