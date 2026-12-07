package main

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// These mechanisms differ in how a wide increment arises. The encoder sees
// only the stored readings and never the generator's events or time intervals.
func counterExceptionWorkloads(rows int) []workload {
	names := [...]string{
		"irregular-pulses", "brief-flow-surge", "reset-and-correction", "dense-wide-steps",
		"small-only", "repeat-batch-cycle",
	}
	var work []workload
	for scenario, name := range names {
		clock := rand.New(rand.NewPCG(25013, uint64(scenario)))
		load := rand.New(rand.NewPCG(44029, uint64(scenario)))
		w := workload{name: name}
		stamp, reading := probeStartTime, int64(120_000)
		fraction := 0.0
		var surge int
		for block := 0; block < 3; block++ {
			values := (column{kind: integerColumn}).resize(rows)
			times := make([]int64, rows)
			for i := range rows {
				step := int64(150_000_000 + clock.IntN(650_000_001))
				var delta int64
				switch name {
				case "irregular-pulses":
					if clock.IntN(71) == 0 {
						step += int64(2+clock.IntN(24)) * 1_000_000_000
					}
					// A pulse total is continuously accumulated between reads.
					fraction += float64(step)/1e9*(1.5+load.Float64()) + load.Float64()*0.1
					delta = int64(fraction)
					fraction -= float64(delta)
				case "brief-flow-surge":
					if surge == 0 && load.IntN(101) == 0 {
						surge = 1 + load.IntN(9)
					}
					delta = int64(load.IntN(3))
					if surge > 0 {
						delta += int64(5 + load.IntN(61))
						surge--
					}
				case "reset-and-correction":
					delta = int64(load.IntN(2))
					if load.IntN(403) == 0 {
						delta = -reading // replacement meter starts at zero
					} else if load.IntN(83) == 0 {
						delta = -int64(2 + load.IntN(35))
					}
				case "dense-wide-steps":
					delta = int64(2 + load.IntN(30))
				case "small-only":
					delta = int64(load.IntN(2))
				case "repeat-batch-cycle":
					// A controller reports small counts each step and discharges
					// several products together at the same points in each cycle.
					step = 500_000_000 + int64(clock.IntN(7)-3)*1_000_000
					phase := (block*rows + i) % 96
					delta = int64(phase % 3)
					if phase >= 12 && phase < 15 {
						delta += 36
					}
				}
				stamp += step
				reading += delta
				values.words[i], times[i] = uint64(reading), stamp
			}
			f := prepare(values)
			f.times = times
			w.blocks = append(w.blocks, f)
		}
		work = append(work, w)
	}
	return work
}

func logCounterDistribution(t *testing.T, w workload) {
	t.Helper()
	var steps []int64
	var histogram [6]int // negative, 0, 1, 2, 3, 4 or more
	for _, f := range w.blocks {
		for i, word := range f.words[1:] {
			steps = append(steps, f.times[i+1]-f.times[i])
			delta := int64(word - f.words[i])
			histogram[int(min(4, max(-1, delta)))+1]++
		}
	}
	slices.Sort(steps)
	median, p95 := steps[len(steps)/2], steps[len(steps)*95/100]
	long, shortLarge, longLarge := 0, 0, 0
	var pairs [2]int
	for _, f := range w.blocks {
		previousException := false
		for i, word := range f.words[1:] {
			delta := word - f.words[i]
			large := int64(delta) > 3
			if f.times[i+1]-f.times[i] >= 2*median {
				long++
				if large {
					longLarge++
				}
			} else if large {
				shortLarge++
			}
			if previousException {
				pairs[1]++
				if delta > 3 {
					pairs[0]++
				}
			}
			previousException = delta > 3 // includes negative changes
		}
	}
	t.Logf("COUNTER_DISTRIBUTION %s rows=%d delta_neg_0_1_2_3_wide=%v dt_median_ms=%.2f dt_p95_ms=%.2f wide_given_long=%d/%d wide_given_regular=%d/%d exception_after_exception=%d/%d",
		w.name, w.blocks[0].rows(), histogram, float64(median)/1e6, float64(p95)/1e6,
		longLarge, long, shortLarge, len(steps)-long, pairs[0], pairs[1])
}

func TestCounterExceptionsBlockFile(t *testing.T) {
	if os.Getenv("QV_COUNTER_EXCEPTION_PROBE") != "1" {
		t.Skip("set QV_COUNTER_EXCEPTION_PROBE=1 to compare counter exceptions")
	}
	for _, rows := range []int{127, 4097, 16384} {
		for _, w := range counterExceptionWorkloads(rows) {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				logCounterDistribution(t, w)
				stamps, _, err := floatProbeTimes(w)
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				codecs := []floatProbeCodec{
					layeredCurrent(integerColumn, rows, -1),
					reviewColumnCodec("columncodec", integerColumn, columncodec.Options{TileRows: 512}),
					reviewColumnCodec("counter-exceptions", integerColumn, columncodec.Options{
						Strategy: columncodec.CounterExceptions, TileRows: 512,
					}),
				}
				for _, codec := range codecs {
					measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
				}
			})
		}
	}
}
