//go:build qv_tick_grid_probe

package main

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func init() {
	inspectMeanMultipliers = func(data []byte) (map[uint64]int, error) {
		var u columncodec.TickGridUsage
		err := u.Inspect(data)
		return u.Multipliers, err
	}
	dictionaryMeanCodec = func(places uint8) floatProbeCodec {
		c := reviewColumnCodec("dictionary-cost", floatColumn, columncodec.Options{Strategy: columncodec.TickRepairs, Decimal: true, Places: places, TileRows: 512, MeanSamples: columncodec.InferMeanSamples})
		write := c.encode
		c.encode = func(f fixture) ([]byte, error) {
			columncodec.SetDictionaryMeanRateProbe(true)
			defer columncodec.SetDictionaryMeanRateProbe(false)
			return write(f)
		}
		return c
	}
	historicalMeanCodec = func(places uint8) floatProbeCodec {
		c := reviewColumnCodec("previous", floatColumn, columncodec.Options{Strategy: columncodec.TickRepairs, Decimal: true, Places: places, TileRows: 512})
		write := c.encode
		c.encode = func(f fixture) ([]byte, error) {
			columncodec.SetTickGridMeanCount(0)
			columncodec.SetTickGridReduction(true)
			columncodec.SetTickGridProbe(true)
			defer columncodec.SetTickGridProbe(false)
			defer columncodec.SetTickGridReduction(false)
			return write(f)
		}
		return c
	}
}

// These source offsets and baselines are fixed. None are read by the codec.
// The initial 1,024 residential readings used to form the hypothesis are
// outside both evaluation windows.
func TestTickGridField(t *testing.T) {
	root := os.Getenv("QV_FIELD_DATA_DIR")
	if root == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the cached public data")
	}
	for _, in := range []struct {
		file, source string
		rows         int
		windows      []fieldWindow
		places       uint8
		fields       []string
	}{
		{"energydata_complete.csv", "appliances", 1536, []fieldWindow{{"early", 8192}, {"late", 16384}}, 3, []string{"RH_1", "T6", "T_out", "rv1"}},
		{"ETTm2.csv", "ett2", 4096, []fieldWindow{{"held", 32768}}, 3, []string{"HUFL", "LULL"}},
		{"41001h2023.csv", "ndbc41001", 4096, []fieldWindow{{"held", 16384}}, 1, []string{"wind_spd", "air_pressure"}},
		{"ambient_temperature_system_failure.csv", "nab-ambient", 1536, []fieldWindow{{"held", 3072}}, 3, []string{"value"}},
		{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 1536, []fieldWindow{{"held", 8192}}, 3, []string{"value"}},
		{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, []fieldWindow{{"held", 0}}, 2, []string{"gage_height_ft", "discharge_cfs"}},
		{"household_power_consumption.txt", "power", 4096, []fieldWindow{{"held", 1_500_000}}, 2, []string{"Voltage", "Global_intensity"}},
		{"BTCUSDT-1m-2023-01.csv", "binance", 4096, []fieldWindow{{"held", 16384}}, 2, []string{"close"}},
	} {
		for _, w := range readFieldFloatWork(t, filepath.Join(root, in.file), in.source, in.rows, in.windows, in.fields) {
			t.Run(w.name, func(t *testing.T) { measureTickGrid(t, w, in.places) })
		}
	}
	// Independent source, derived column: compute a mean from each 15 actual
	// minute readings, retaining their order, missingness and last timestamp.
	raw := readFieldFloatWork(t, filepath.Join(root, "household_power_consumption.txt"), "power", 15360,
		[]fieldWindow{{"derived", 300000}}, []string{"Global_active_power"})[0]
	means := powerWindowMeans(raw)
	t.Run(means.name, func(t *testing.T) { measureTickGrid(t, means, 3) })
}

// Reserved after noticing that shorter repairs could still give Zstd more
// literals. These source intervals do not overlap the discovery or field runs.
func TestTickGridUnseen(t *testing.T) {
	root := os.Getenv("QV_FIELD_DATA_DIR")
	if root == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the cached public data")
	}
	fields := []string{"RH_1", "T6", "T_out", "RH_5", "T4"}
	work := readFieldFloatWork(t, filepath.Join(root, "energydata_complete.csv"), "appliances", 1536,
		[]fieldWindow{{"reserved-a", 4096}, {"reserved-b", 12288}}, fields)
	first := make([]tickGridTrial, len(fields))
	var totalOld, totalChosen int64
	for i, w := range work {
		t.Run(w.name, func(t *testing.T) {
			b := measureTickGrid(t, w, 3)
			if i < len(first) {
				first[i] = b
				return
			}
			// Make the decision exclusively on A. On B, look up only the
			// two previously chosen routes. Equal sizes favor the older route.
			a := first[i-len(first)]
			if a.results == nil {
				t.Skip("both reserved windows are required for transfer")
			}
			old, chosen := b.results[a.old], b.results[a.chosen]
			totalOld += old.diskBytes
			totalChosen += chosen.diskBytes
			t.Logf("GRID_TRANSFER %s %s %s %d %d", w.name, a.old, a.chosen, old.diskBytes, chosen.diskBytes)
		})
	}
	if totalOld > 0 {
		t.Logf("GRID_TRANSFER_TOTAL %d %d", totalOld, totalChosen)
	}
	raw := readFieldFloatWork(t, filepath.Join(root, "household_power_consumption.txt"), "power", 15360,
		[]fieldWindow{{"reserved", 800000}}, []string{"Global_active_power"})[0]
	w := powerWindowMeans(raw)
	w.name += "-reserved"
	t.Run(w.name, func(t *testing.T) { measureTickGrid(t, w, 3) })
}

func powerWindowMeans(raw workload) workload {
	out, _ := powerMeansWithCounts(raw)
	return out
}

func powerMeansWithCounts(raw workload) (workload, [16]int) {
	out, counts := makeInferenceMeans(raw, 15, nil)
	out.name = "derived-power-15-minute-mean"
	return out, [16]int(counts)
}

func TestTickGridControls(t *testing.T) {
	// All three see the same random-walk ticks, sample times and noise draws.
	// Only the number of values exposed to continuous noise changes.
	for _, interval := range []int{0, 31, 1} {
		w := workload{name: fmt.Sprintf("control-seven-readings-noise-every-%d", interval)}
		rng := rand.New(rand.NewPCG(137, 905))
		level, stamp := 2000, int64(1_700_000_000_000_000_000)
		for range 2 {
			c := (column{kind: floatColumn}).resize(1536)
			times := make([]int64, c.rows())
			for i := range c.words {
				level += rng.IntN(9) - 4
				var sum float64
				for range 7 {
					sum += float64(level+rng.IntN(31)-15) / 100
				}
				mean := sum / 7
				jitter := (rng.Float64() - .5) / 100
				if interval > 0 && i%interval == 0 {
					mean += jitter
				}
				c.words[i] = math.Float64bits(mean)
				stamp += int64(800+rng.IntN(401)) * 1_000_000
				times[i] = stamp
			}
			block := prepare(c)
			block.times = times
			w.blocks = append(w.blocks, block)
		}
		t.Run(w.name, func(t *testing.T) {
			usage := measureTickGrid(t, w, 2).usage
			if (interval == 1) != (usage.Rows == 0) || interval != 1 && usage.Divisors[7] == 0 {
				t.Fatalf("control failed to exercise the intended representation: %+v", usage)
			}
		})
	}
}

type tickGridTrial struct {
	usage       columncodec.TickGridUsage
	results     map[string]zstdProbeResult
	old, chosen string
}

func measureTickGrid(t *testing.T, w workload, places uint8) tickGridTrial {
	t.Helper()
	dir := t.TempDir()
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { columncodec.SetTickGridProbe(false); columncodec.SetTickGridReduction(false) })
	columncodec.SetTickGridProbe(false)
	current := layeredCurrent(floatColumn, w.blocks[0].rows(), -1)
	if w.blocks[0].valid != nil {
		current = layeredWithNulls(current, floatColumn)
	}
	current.name = "xdmi"
	best := measureZstdCooperation(t, current, w, stamps, filepath.Join(dir, "xdmi.tsb"))
	bestName := current.name
	trial := tickGridTrial{results: map[string]zstdProbeResult{bestName: best}, chosen: bestName}
	var decimal zstdProbeResult
	var usage columncodec.TickGridUsage
	var oldPayloads [][]byte
	for _, r := range []struct {
		name     string
		strategy columncodec.Strategy
		group    int
	}{
		{"auto-512", columncodec.Auto, 512}, {"auto-4096", columncodec.Auto, 4096},
		{"binary32-decimal", columncodec.Binary32Decimal, 512}, {"binary32-rows-512", columncodec.Binary32Rows, 512},
		{"binary32-rows-4096", columncodec.Binary32Rows, 4096}, {"dictionary-4096", columncodec.FloatDictionary, 4096},
		{"tick-decimal", columncodec.TickRepairs, 512}, {"tick-grid", columncodec.TickRepairs, 512},
		{"tick-grid-reduced", columncodec.TickRepairs, 512},
	} {
		probe := r.name == "tick-grid" || r.name == "tick-grid-reduced"
		columncodec.SetTickGridProbe(probe)
		columncodec.SetTickGridReduction(r.name == "tick-grid-reduced")
		codec := reviewColumnCodec(r.name, floatColumn, columncodec.Options{
			Strategy: r.strategy, TileRows: r.group, Decimal: true, Places: places,
		})
		result := measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, r.name+".tsb"))
		trial.results[r.name] = result
		if result.diskBytes < trial.results[trial.chosen].diskBytes {
			trial.chosen = r.name
		}
		if !probe && result.diskBytes < best.diskBytes {
			best, bestName = result, r.name
		}
		if r.strategy != columncodec.TickRepairs {
			continue
		}
		rows := len(w.blocks) * w.blocks[0].rows()
		cpu, decode := tickGridColumnCosts(t, w, codec)
		t.Logf("FIELD_DECODE %s %s %.2f %s", w.name, r.name, decode, cooperativeTimingUnit)
		t.Logf("GRID_STAGE %s %s %.2f %s", w.name, r.name, cpu, cooperativeTimingUnit)
		usage = columncodec.TickGridUsage{}
		for i, f := range w.blocks {
			b, err := codec.encode(f)
			if err != nil {
				t.Fatal(err)
			}
			before := usage.Rows
			if err := usage.Inspect(b); err != nil {
				t.Fatal(err)
			}
			if !probe {
				oldPayloads = append(oldPayloads, bytes.Clone(b))
				continue
			}
			if (before == usage.Rows) != bytes.Equal(oldPayloads[i], b) {
				t.Fatal("reference descriptor and actual payload change disagree")
			}
		}
		if usage.AllRows > 0 {
			// Each part compressed independently without timestamps or a shared
			// history. These two diagnostic sizes do not sum to the file size.
			z := tsdb.ZstdCompressor{}
			t.Logf("GRID_PARTS %s %s %d %d %d %d %d layouts=%v", w.name, r.name, usage.AllRows,
				len(usage.IntegerStream), len(z.Encode(usage.IntegerStream)), len(usage.RepairStream), len(z.Encode(usage.RepairStream)), usage.Layouts)
		}
		if !probe {
			decimal = result
			continue
		}
		var factors []string
		for d, n := range usage.Divisors {
			if n > 0 {
				factors = append(factors, fmt.Sprintf("%d=%d", d, n))
			}
		}
		t.Logf("GRID_RESULT %s %s %d %d %s %d %d %.2f %.2f %d %d %d %d %d reduced=%d divisors=%s",
			w.name, r.name, rows, decimal.diskBytes, bestName, best.diskBytes, result.diskBytes, decimal.totalCost, result.totalCost,
			usage.Rows, usage.OldWide, usage.NewWide, usage.OldVarintBytes, usage.NewVarintBytes, usage.ReducedGroups, strings.Join(factors, ","))
	}
	trial.old, trial.usage = bestName, usage
	return trial
}

func tickGridColumnCosts(t *testing.T, w workload, codec floatProbeCodec) (encode, decode float64) {
	t.Helper()
	rows := len(w.blocks) * w.blocks[0].rows()
	encoded := make([][]byte, len(w.blocks))
	for i, f := range w.blocks {
		b, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		encoded[i] = bytes.Clone(b)
	}
	encode = measureCooperativeCost(t, rows, func() error {
		for _, f := range w.blocks {
			if _, err := codec.encode(f); err != nil {
				return err
			}
		}
		return nil
	})
	decode = measureCooperativeCost(t, rows, func() error {
		for i, f := range w.blocks {
			got, err := codec.decode(encoded[i], f.rows())
			if err != nil {
				return err
			}
			if got.rows() != f.rows() {
				return errBlock
			}
		}
		return nil
	})
	return encode, decode
}

func TestTickGridTiming(t *testing.T) {
	root := os.Getenv("QV_FIELD_DATA_DIR")
	if root == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the cached public data")
	}
	work := readFieldFloatWork(t, filepath.Join(root, "energydata_complete.csv"), "appliances", 1536,
		[]fieldWindow{{"timing", 12288}}, []string{"RH_1", "T6", "T_out", "rv1"})
	raw := readFieldFloatWork(t, filepath.Join(root, "household_power_consumption.txt"), "power", 15360,
		[]fieldWindow{{"timing", 800000}}, []string{"Global_active_power"})[0]
	work = append(work, powerWindowMeans(raw))
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			t.Cleanup(func() { columncodec.SetTickGridProbe(false); columncodec.SetTickGridReduction(false) })
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			var samples [2][3][]float64 // each arm: value encode, encode+Zstd+CRC, value decode
			for i, arm := range [...]int{0, 1, 1, 0, 1, 0, 0, 1} {
				columncodec.SetTickGridProbe(arm == 1)
				// Earlier window selected refinement alone for outdoor temperature.
				reduced := w.name != "appliances-T_out-timing"
				columncodec.SetTickGridReduction(arm == 1 && reduced)
				name := "tick-decimal"
				if arm == 1 {
					name = "tick-grid"
					if reduced {
						name = "tick-grid-reduced"
					}
				}
				codec := reviewColumnCodec(name, floatColumn, columncodec.Options{Decimal: true, Places: 3, TileRows: 512, Strategy: columncodec.TickRepairs})
				result := measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, fmt.Sprintf("%d.tsb", i)))
				enc, dec := tickGridColumnCosts(t, w, codec)
				for j, v := range [...]float64{enc, result.totalCost, dec} {
					samples[arm][j] = append(samples[arm][j], v)
				}
			}
			for arm, byOperation := range samples {
				var median [3]float64
				for i, times := range byOperation {
					slices.Sort(times)
					median[i] = (times[1] + times[2]) / 2
				}
				t.Logf("GRID_TIMING %s %d %.2f %.2f %.2f %s", w.name, arm, median[0], median[1], median[2], cooperativeTimingUnit)
			}
		})
	}
}
