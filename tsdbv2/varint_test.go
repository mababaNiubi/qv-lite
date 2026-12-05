package tsdbv2

import (
	"encoding/binary"
	"os"
	"runtime"
	"slices"
	"testing"
)

// TestVarintCost prices one varint on its own, written at an index by hand
// or appended through encoding/binary into a buffer that has room, for
// values of one, two and three bytes. The frame's encoder makes three of
// them per row, so their unit cost says how much of a row is varints.
// Enable with QV2_AB=1.
func TestVarintCost(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	if threadCycles() == 0 {
		t.Skip("thread cycles cannot be read here")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	t.Logf("thread cycles per second while busy: %.3f GHz", threadCyclesPerSecond()/1e9)
	const n, passes, runs = 256 * 384, 8, 9
	type vals struct {
		name string
		v    []int64
	}
	set := []vals{
		{"one byte (0..127)", make([]int64, n)},
		{"two bytes (128..16383)", make([]int64, n)},
		{"three bytes (16384..2M)", make([]int64, n)},
	}
	for i := range set[0].v {
		set[0].v[i] = int64(i % 128)
		set[1].v[i] = 128 + int64(i%16000)
		set[2].v[i] = 16384 + int64(i%2000000)
	}
	var c col
	var b []byte
	sink := 0
	type rung struct {
		name string
		f    func(v []int64)
	}
	rungs := []rung{
		{"read a value", func(v []int64) {
			s := int64(0)
			for i := range v {
				s += v[i]
			}
			sink += int(s)
		}},
		{"hand-written, at an index", func(v []int64) {
			c.n = 0
			for i := range v {
				c.varint(v[i])
			}
			sink += c.n
		}},
		{"encoding/binary, buffer with room", func(v []int64) {
			b = b[:0]
			for i := range v {
				b = binary.AppendVarint(b, v[i])
			}
			sink += len(b)
		}},
	}
	samples := make([][]float64, len(set)*len(rungs))
	for r := 0; r < runs; r++ {
		for k, s := range set {
			for i, g := range rungs {
				c0 := threadCycles()
				for p := 0; p < passes; p++ {
					g.f(s.v)
				}
				samples[k*len(rungs)+i] = append(samples[k*len(rungs)+i], cyclesToNanos(threadCycles()-c0)/float64(passes*n))
			}
		}
	}
	t.Logf("%d values x %d passes per run, fastest of %d interleaved runs; ns per value:", n, passes, runs)
	for k, s := range set {
		for i, g := range rungs {
			t.Logf("  %-28s %-34s %6.1f", s.name, g.name, slices.Min(samples[k*len(rungs)+i]))
		}
	}
	_ = sink
}
