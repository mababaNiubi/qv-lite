package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Use only candidates and parameters carried over from earlier comparisons.
// Offsets deliberately move the same series to different source periods.
func TestFieldColumnCodecSelection(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the public inputs listed in cmd/tscompressbench/README.md")
	}
	inputs := []struct {
		file, source string
		rows         int
		windows      []fieldWindow
		fields       []string
		strategy     columncodec.Strategy
		places       uint8
	}{
		{"ETTm2.csv", "ett2", 4096, []fieldWindow{{"new-window", 32768}}, []string{"HUFL"}, columncodec.Binary32Rows, 3},
		{"41001h2023.csv", "ndbc41001", 4096, []fieldWindow{{"new-window", 16384}}, []string{"wind_spd", "air_pressure"}, columncodec.Binary32Decimal, 1},
		{"46042h2023.csv", "ndbc46042", 4096, []fieldWindow{{"new-window", 16384}}, []string{"wind_spd", "air_pressure"}, columncodec.Binary32Decimal, 1},
		{"energydata_complete.csv", "appliances", 1536, []fieldWindow{{"new-window", 16384}}, []string{"RH_1", "T6"}, columncodec.TickRepairs, 3},
		{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 1536, []fieldWindow{{"new-window", 8192}}, []string{"value"}, columncodec.TickRepairs, 3},
		{"household_power_consumption.txt", "power", 4096, []fieldWindow{{"earlier", 500_000}, {"later", 1_500_000}}, []string{"Global_intensity", "Sub_metering_1"}, columncodec.FloatDictionary, 3},
		{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, []fieldWindow{{"baseline-check", 0}, {"later-baseline-check", 4096}}, []string{"gage_height_ft"}, columncodec.Auto, 2},
	}
	for _, input := range inputs {
		for _, w := range readFieldFloatWork(t, filepath.Join(dir, input.file), input.source, input.rows, input.windows, input.fields) {
			t.Run(w.name, func(t *testing.T) { measureFieldColumnCodecSelection(t, w, input.strategy, input.places) })
		}
	}
}

func measureFieldColumnCodecSelection(t *testing.T, w workload, strategy columncodec.Strategy, places uint8) {
	t.Helper()
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	baseline := layeredWithNulls(layeredCurrent(floatColumn, w.blocks[0].rows(), -1), floatColumn)
	baseline.name = "current-xdmi-lossless"
	opts := columncodec.Options{Decimal: true, Places: places, TileRows: 512}
	codecs := []floatProbeCodec{baseline, reviewColumnCodec("auto", floatColumn, opts)}
	if strategy != columncodec.Auto {
		opts.Strategy = strategy
		if strategy == columncodec.FloatDictionary {
			opts.TileRows = 0 // Use the strategy's default 4,096 rows.
		}
		codecs = append(codecs, reviewColumnCodec("candidate", floatColumn, opts))
	}
	for _, codec := range codecs {
		measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
		logFieldDecodeCost(t, w, codec)
	}
}
