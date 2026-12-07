package main

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func withMillisecondClock(w workload, offGrid bool) workload {
	w.blocks = slices.Clone(w.blocks)
	for i := range w.blocks {
		f := &w.blocks[i]
		f.times = slices.Clone(f.times)
		for j, stamp := range f.times {
			f.times[j] = stamp / int64(time.Millisecond) * int64(time.Millisecond)
		}
		if offGrid {
			f.times[len(f.times)/2]++
		}
	}
	return w
}

// Keep the exact multiset of increments, the first value and the last value
// in every tile. Only the order of increments within the tile can change.
func shuffleTileIncrements(w workload, tileRows int) workload {
	w.blocks = slices.Clone(w.blocks)
	rng := rand.New(rand.NewPCG(57131, 19681))
	steps := make([]uint64, tileRows-1)
	for i, f := range w.blocks {
		c := f.column
		c.words = slices.Clone(c.words)
		for first := 0; first < len(c.words); first += tileRows {
			end := min(first+tileRows, len(c.words))
			tileSteps := steps[:end-first-1]
			for j := range tileSteps {
				tileSteps[j] = f.words[first+j+1] - f.words[first+j]
			}
			rng.Shuffle(len(tileSteps), func(i, j int) {
				tileSteps[i], tileSteps[j] = tileSteps[j], tileSteps[i]
			})
			for j, step := range tileSteps {
				c.words[first+j+1] = c.words[first+j] + step
			}
		}
		w.blocks[i] = prepare(c)
		w.blocks[i].times = f.times
	}
	return w
}

func TestCompressionAttribution(t *testing.T) {
	if os.Getenv("QV_COMPRESSION_ATTRIBUTION") != "1" {
		t.Skip("set QV_COMPRESSION_ATTRIBUTION=1 for the paired clock and order audit")
	}
	const rows, tileRows = 16_384, 512
	type comparison struct {
		name string
		data workload
	}
	for _, w := range counterExceptionWorkloads(rows) {
		if w.name != "irregular-pulses" && w.name != "brief-flow-surge" && w.name != "repeat-batch-cycle" {
			continue
		}
		ms := withMillisecondClock(w, false)
		cases := []comparison{
			{"source-clock", w},
			{"millisecond-clock", ms},
			{"one-off-grid-per-block", withMillisecondClock(w, true)},
		}
		if w.name != "irregular-pulses" {
			cases = append(cases, comparison{"shuffled-increments", shuffleTileIncrements(ms, tileRows)})
		}
		for _, trial := range cases {
			t.Run(w.name+"/"+trial.name, func(t *testing.T) {
				stamps, _, err := floatProbeTimes(trial.data)
				if err != nil {
					t.Fatal(err)
				}
				logCounterDistribution(t, trial.data)
				t.Logf("ATTRIBUTION %s %s time_stage_bytes=%d", w.name, trial.name, timeStageSize(stamps))
				dir := t.TempDir()
				for _, codec := range []floatProbeCodec{
					layeredCurrent(integerColumn, rows, -1),
					reviewColumnCodec("counter-exceptions", integerColumn, columncodec.Options{
						Strategy: columncodec.CounterExceptions, TileRows: tileRows,
					}),
				} {
					measureZstdCooperation(t, codec, trial.data, stamps, filepath.Join(dir, codec.name+".tsb"))
				}
			})
		}
	}
}
