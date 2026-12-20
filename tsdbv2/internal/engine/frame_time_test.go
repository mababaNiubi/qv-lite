package engine

import (
	"bytes"
	"testing"
)

// A late timestamp change must reconstruct a zero prefix even when an older
// frame left nonzero bytes there. A constant frame needs no time scratch.
func TestWALTimeColumnStartsAtFirstChange(t *testing.T) {
	const rows = 512
	var got frameBuilder
	var want frameBuilderRef
	for _, split := range []int{0, rows - 1, rows, 3, 257} {
		got.reset(100, rows)
		want.reset(100, rows)
		for i := range rows {
			ts := int64(100)
			if i >= split && (i-split)%2 == 0 {
				ts = 9 // also return to the base after the first change
			}
			got.add(uint32(i+1), ts, false, 0, float64(i))
			want.add(uint32(i+1), ts, false, 0, float64(i))
			if i < split && got.time.n != 0 {
				t.Fatalf("time column already contains %d bytes before row %d", got.time.n, split)
			}
		}
		if !bytes.Equal(got.appendColumns(nil, 0), want.appendColumns(nil, 0)) {
			t.Fatalf("WAL bytes differ at split %d", split)
		}
	}
}

func BenchmarkWALFrameBuild(b *testing.B) {
	const rows = 512
	for _, tc := range []struct {
		name string
		step int
	}{{"one_clock", rows}, {"two_clocks", rows / 2}, {"changing", 1}} {
		b.Run(tc.name, func(b *testing.B) {
			var times [rows]int64
			for i := range times {
				times[i] = testBase + int64(i/tc.step)*3_600_000_000_000
			}
			var frame frameBuilder
			var dst []byte
			b.ReportAllocs()
			for b.Loop() {
				frame.reset(times[0], rows)
				for i := range times {
					frame.add(uint32(i+1), times[i], false, 0, float64(i))
				}
				dst = frame.appendColumns(dst[:0], 0)
			}
		})
	}
}
