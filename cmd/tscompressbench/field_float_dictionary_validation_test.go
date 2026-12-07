package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Keep these offsets fixed across codecs. Two consecutive blocks form each
// window. The second windows are disjoint from the first ones.
func TestFieldFloatDictionaryValidation(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the public inputs listed in cmd/tscompressbench/README.md")
	}
	inputs := []struct {
		file, source string
		blockRows    int
		windows      []fieldWindow
		fields       []string
	}{
		{"ETTm1.csv", "ett1", 4096, []fieldWindow{{"reference", 16384}}, []string{"LULL"}},
		{"ETTm2.csv", "ett2", 4096, []fieldWindow{{"earlier", 16384}, {"later", 60000}}, []string{"LULL", "HUFL"}},
		{"41001h2023.csv", "ndbc41001", 4096, []fieldWindow{{"atlantic", 32768}}, []string{"sea_surface_temperature", "wind_spd"}},
		{"46042h2023.csv", "ndbc46042", 4096, []fieldWindow{{"pacific", 4096}}, []string{"sea_surface_temperature", "wind_spd"}},
		{"ambient_temperature_system_failure.csv", "nab-ambient", 2048, []fieldWindow{{"control", 1024}}, []string{"value"}},
		{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 2048, []fieldWindow{{"control", 1024}}, []string{"value"}},
		{"household_power_consumption.txt", "power", 4096, []fieldWindow{{"middle", 1_000_000}}, []string{"Voltage", "Global_active_power", "Global_intensity", "Sub_metering_1"}},
		{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, []fieldWindow{{"early", 0}, {"late", 4096}}, []string{"gage_height_ft", "discharge_cfs"}},
		{"BTCUSDT-1m-2023-01.csv", "binance", 4096, []fieldWindow{{"early", 0}, {"late", 28_800}}, []string{"close", "volume"}},
	}
	for _, input := range inputs {
		for _, w := range readFieldFloatWork(t, filepath.Join(dir, input.file), input.source, input.blockRows, input.windows, input.fields) {
			t.Run(w.name, func(t *testing.T) { measureFieldFloatDictionary(t, w) })
		}
	}
}

func measureFieldFloatDictionary(t *testing.T, w workload) {
	t.Helper()
	rows := w.blocks[0].rows()
	reference := columncodec.Options{Strategy: columncodec.Auto, Decimal: true, Places: 3, TileRows: 512}
	switch {
	case strings.HasPrefix(w.name, "ett"):
		reference.Strategy = columncodec.Binary32Rows
	case strings.HasPrefix(w.name, "ndbc"):
		reference.Strategy, reference.Places = columncodec.Binary32Decimal, 1
	case strings.Contains(w.name, "gage_height_ft"), strings.Contains(w.name, "binance-close"):
		reference.Places = 2
	case strings.Contains(w.name, "binance-volume"):
		reference.Places = 8
	}
	if strings.HasPrefix(w.name, "usgs") {
		scale := 1.0
		if strings.Contains(w.name, "gage_height_ft") {
			scale = 100
		}
		logFieldDictionarySteps(t, w, scale)
	}
	options := reference
	options.Strategy, options.TileRows = columncodec.FloatDictionary, rows
	candidate := reviewColumnCodec("float-dictionary", floatColumn, options)
	options.Strategy = columncodec.Binary32Rows
	fallback := reviewColumnCodec("same-tile-binary32", floatColumn, options)
	for i, f := range w.blocks {
		distinct := make(map[uint64]struct{})
		present, adjacent := 0, 0
		for j, word := range f.words {
			if f.isValid(j) {
				present++
				distinct[word] = struct{}{}
				if j > 0 && f.isValid(j-1) && f.words[j-1] == word {
					adjacent++
				}
			}
		}
		got, err := candidate.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		other, err := fallback.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		used := !bytes.Equal(got, other)
		if used && len(distinct) > fieldFloatDictionaryLimit {
			t.Fatal("rejected dictionary changed fallback bytes")
		}
		t.Logf("DICTIONARY_TILE %s block=%d start=%s present=%d distinct=%d reused=%d adjacent=%d used=%t",
			w.name, i, time.Unix(0, f.times[0]).UTC().Format(time.RFC3339), present, len(distinct), present-len(distinct), adjacent, used)
	}
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	current := layeredWithNulls(layeredCurrent(floatColumn, rows, -1), floatColumn)
	current.name = "current-xdmi-lossless"
	for _, codec := range []floatProbeCodec{current, reviewColumnCodec("columncodec-reference", floatColumn, reference), fallback, candidate} {
		measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
		logFieldDecodeCost(t, w, codec)
		if codec.name == fallback.name || codec.name == candidate.name {
			cost := measureCooperativeCost(t, rows*len(w.blocks), func() error {
				for _, f := range w.blocks {
					if _, err := codec.encode(f); err != nil {
						return err
					}
				}
				return nil
			})
			t.Logf("DICTIONARY_ENCODE %s %s %.2f %s", w.name, codec.name, cost, cooperativeTimingUnit)
		}
	}
}

// Count differences on the published measurement grid, so subtracting rounded
// floating-point values cannot turn a single physical step into several values.
func logFieldDictionarySteps(t *testing.T, w workload, scale float64) {
	t.Helper()
	counts := make(map[int64]int)
	pairs, offGrid := 0, 0
	for _, f := range w.blocks {
		for row := 1; row < f.rows(); row++ {
			if !f.isValid(row-1) || !f.isValid(row) {
				continue
			}
			pairs++
			previous, left := scaledWord(f.words[row-1], scale)
			current, right := scaledWord(f.words[row], scale)
			if !left || !right {
				offGrid++
				continue
			}
			counts[int64(current)-int64(previous)]++
		}
	}
	t.Logf("DICTIONARY_STEP %s pairs=%d off_grid=%d distinct_steps=%d counts=%v", w.name, pairs, offGrid, len(counts), counts)
}
