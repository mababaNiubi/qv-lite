package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Freeze both windows and the candidate set before encoding. Field names
// locate inputs and the supplied scale is a trial parameter. No field identity
// or value from the second window participates in the choice.
func TestFieldFloatPolicyHoldout(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the public field data directory")
	}
	inputs := []struct {
		file, source  string
		rows          int
		first, second int
		places        uint8
		fields        []string
	}{
		{"ETTm2.csv", "ett2", 4096, 16384, 60000, 3, []string{"LULL", "HUFL"}},
		{"41001h2023.csv", "ndbc41001", 4096, 16384, 32768, 1, []string{"sea_surface_temperature", "wind_spd"}},
		{"46042h2023.csv", "ndbc46042", 4096, 4096, 16384, 1, []string{"sea_surface_temperature", "wind_spd"}},
		{"household_power_consumption.txt", "power", 4096, 500_000, 1_500_000, 3, []string{"Global_active_power", "Global_intensity", "Voltage", "Sub_metering_1"}},
		{"energydata_complete.csv", "appliances", 1536, 8192, 16384, 3, []string{"RH_1", "T6"}},
		{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, 0, 4096, 2, []string{"gage_height_ft", "discharge_cfs"}},
		{"ambient_temperature_system_failure.csv", "nab-ambient", 1536, 0, 4096, 3, []string{"value"}},
		{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 1536, 0, 8192, 3, []string{"value"}},
		{"BTCUSDT-1m-2023-01.csv", "binance", 4096, 0, 28_800, 2, []string{"close"}},
		{"BTCUSDT-1m-2023-01.csv", "binance", 4096, 0, 28_800, 8, []string{"volume"}},
	}
	for _, input := range inputs {
		work := readFieldFloatWork(t, filepath.Join(dir, input.file), input.source, input.rows,
			[]fieldWindow{{"calibration", input.first}, {"holdout", input.second}}, input.fields)
		for i, name := range input.fields {
			t.Run(input.source+"-"+name, func(t *testing.T) {
				measureFieldFloatPolicy(t, work[i], work[len(input.fields)+i], input.places)
			})
		}
	}
}

func measureFieldFloatPolicy(t *testing.T, calibration, holdout workload, places uint8) {
	t.Helper()
	current := layeredWithNulls(layeredCurrent(floatColumn, calibration.blocks[0].rows(), -1), floatColumn)
	current.name = "xdmi"
	codecs := []floatProbeCodec{current}
	for _, route := range []struct {
		name     string
		strategy columncodec.Strategy
		rows     int
	}{
		{"auto-512", columncodec.Auto, 512},
		{"auto-4096", columncodec.Auto, 4096},
		{"tick-repairs", columncodec.TickRepairs, 512},
		{"binary32-decimal", columncodec.Binary32Decimal, 512},
		{"binary32-rows-512", columncodec.Binary32Rows, 512},
		{"binary32-rows-4096", columncodec.Binary32Rows, 4096},
		{"dictionary-4096", columncodec.FloatDictionary, 4096},
	} {
		codecs = append(codecs, reviewColumnCodec(route.name, floatColumn, columncodec.Options{
			Strategy: route.strategy, Decimal: true, Places: places, TileRows: route.rows,
		}))
	}
	measure := func(w workload) []zstdProbeResult {
		stamps, _, err := floatProbeTimes(w)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		results := make([]zstdProbeResult, len(codecs))
		for i, codec := range codecs {
			results[i] = measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
		}
		return results
	}
	const cpuBudget = 1.10 // Same offline comparison budget as TestProfiledZstdSelection.
	best := func(results []zstdProbeResult) int {
		choice := 0
		for i, r := range results {
			// For identical file sizes, keep the earlier candidate. Small
			// timing fluctuations should not prefer a redundant trial.
			if r.diskBytes < results[choice].diskBytes && r.totalCost <= results[0].totalCost*cpuBudget {
				choice = i
			}
		}
		return choice
	}
	first := measure(calibration)
	base := best(first[:3]) // Current plus Auto at both tile sizes.
	selected := best(first)
	later := measure(holdout)
	oracle := best(later)
	dictionary, fallback := codecs[len(codecs)-1], codecs[len(codecs)-2]
	var dictionaryBlocks int
	for _, f := range holdout.blocks {
		withDictionary, err := dictionary.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		withoutDictionary, err := fallback.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(withDictionary, withoutDictionary) {
			dictionaryBlocks++
		}
	}
	t.Logf("FLOAT_POLICY %s %s %s %s %d %d %d %d %.2f %.2f %.2f dict_blocks=%d/%d",
		holdout.name, codecs[base].name, codecs[selected].name, codecs[oracle].name,
		later[0].diskBytes, later[base].diskBytes, later[selected].diskBytes, later[oracle].diskBytes,
		later[0].totalCost, later[base].totalCost, later[selected].totalCost, dictionaryBlocks, len(holdout.blocks))
}
