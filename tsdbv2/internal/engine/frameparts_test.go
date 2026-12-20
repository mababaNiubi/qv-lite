package engine

import (
	"encoding/binary"
	"math"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"
)

// TestFrameParts prices the pieces of the WAL frame's encoding one by one
// on prepared rows, with no database open: the rounding to the table's
// precision, the three varints of a row, the builder's add, and the whole
// frame with its checksum. The cost is the calling thread's cycles per row,
// the fastest of several interleaved runs. Enable with QV2_AB=1.
func TestFrameParts(t *testing.T) {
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
	type row struct {
		sid uint32
		TS  int64
		v   float64
	}
	rows := make([]row, n)
	base := abBase + 1234567*int64(time.Millisecond)
	for i := range rows {
		rows[i] = row{uint32(i % 1000), base + int64(i)*int64(time.Millisecond), float64(i%100003) * 0.01}
	}
	var f frameBuilder
	sink := uint64(0)
	mul := pow10[2]
	scaled := make([]int64, n)
	rounded := make([]float64, n)
	for i := range rows {
		rounded[i], scaled[i], _ = roundValue(rows[i].v, mul)
	}
	type rung struct {
		name string
		f    func()
	}
	rungs := []rung{
		{"read a row", func() {
			for i := range rows {
				sink += uint64(rows[i].TS)
			}
		}},
		{"rounding to the table precision", func() {
			for i := range rows {
				rounded[i], scaled[i], _ = roundValue(rows[i].v, mul)
			}
		}},
		{"math.Round alone", func() {
			for i := range rows {
				scaled[i] = int64(math.Round(rows[i].v * mul))
			}
		}},
		{"three AppendVarint per row", func() {
			var a, b, c []byte
			for i := range rows {
				a = binary.AppendVarint(a[:0], int64(rows[i].sid))
				b = binary.AppendVarint(b[:0], rows[i].TS-base)
				c = binary.AppendVarint(c[:0], scaled[i])
			}
			sink += uint64(len(a) + len(b) + len(c))
		}},
		{"builder.add alone", func() {
			for start := 0; start < n; start += 256 {
				f.reset(base, 256)
				for i := start; i < start+256; i++ {
					f.add(rows[i].sid, rows[i].TS, true, scaled[i], rounded[i])
				}
				sink += uint64(f.rows)
			}
		}},
		{"builder.add per batch, buffers kept", func() {
			// The real worker encodes straight into the WAL buffer's frame,
			// so this is the same with finish into a reused slice.
			buf := make([]byte, 0, 4096)
			for start := 0; start < n; start += 256 {
				f.reset(base, 256)
				for i := start; i < start+256; i++ {
					f.add(rows[i].sid, rows[i].TS, true, scaled[i], rounded[i])
				}
				buf = f.finishBlockFrame(buf[:0], 2)
				sink += uint64(len(buf))
			}
		}},
		{"rounding and add, as the worker does", func() {
			for start := 0; start < n; start += 256 {
				f.reset(base, 256)
				for i := start; i < start+256; i++ {
					v, k, ok := roundValue(rows[i].v, mul)
					f.add(rows[i].sid, rows[i].TS, ok, k, v)
				}
				sink += uint64(f.rows)
			}
		}},
		{"reference: add through encoding/binary", func() {
			var g frameBuilderRef
			for start := 0; start < n; start += 256 {
				g.reset(base, 256)
				for i := start; i < start+256; i++ {
					g.add(rows[i].sid, rows[i].TS, true, scaled[i], rounded[i])
				}
				sink += uint64(g.rows)
			}
		}},
		{"reference: rounding and add", func() {
			var g frameBuilderRef
			for start := 0; start < n; start += 256 {
				g.reset(base, 256)
				for i := start; i < start+256; i++ {
					v, k, ok := roundValue(rows[i].v, mul)
					g.add(rows[i].sid, rows[i].TS, ok, k, v)
				}
				sink += uint64(g.rows)
			}
		}},
	}
	samples := make([][]float64, len(rungs))
	for r := 0; r < runs; r++ {
		for i, g := range rungs {
			c0 := threadCycles()
			for k := 0; k < passes; k++ {
				g.f()
			}
			samples[i] = append(samples[i], cyclesToNanos(threadCycles()-c0)/float64(passes*n))
		}
	}
	t.Logf("%d rows x %d passes per run, fastest of %d interleaved runs; ns per row:", n, passes, runs)
	for i, g := range rungs {
		t.Logf("  %-42s %6.1f", g.name, slices.Min(samples[i]))
	}
	_ = sink
}
