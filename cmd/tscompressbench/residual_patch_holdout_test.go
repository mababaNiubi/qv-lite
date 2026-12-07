//go:build qv_residual_patch_probe

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// The data windows and the compared strategies are fixed before encoding.
// A field's scale is the same for each strategy and patch representation.
func TestResidualPatchLayoutHoldout(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the public inputs")
	}
	for _, in := range []struct {
		file, source string
		rows, start  int
		places       uint8
		fields       []string
	}{
		{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, 0, 2, []string{"gage_height_ft", "discharge_cfs"}},
		{"41001h2023.csv", "ndbc41001", 4096, 16384, 1, []string{"sea_surface_temperature", "wind_spd", "air_pressure"}},
		{"46042h2023.csv", "ndbc46042", 4096, 16384, 1, []string{"sea_surface_temperature", "wind_spd", "air_pressure"}},
		{"energydata_complete.csv", "appliances", 4096, 0, 3, []string{"RH_1", "T6"}},
		{"ambient_temperature_system_failure.csv", "nab-ambient", 1536, 3072, 3, []string{"value"}},
		{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 1536, 0, 3, []string{"value"}},
		{"ETTm1.csv", "ett1", 4096, 32768, 3, []string{"LULL"}},
		{"ETTm2.csv", "ett2", 4096, 32768, 3, []string{"LULL", "HUFL"}},
		{"household_power_consumption.txt", "power", 4096, 1500000, 2, []string{"Voltage", "Global_intensity"}},
		{"BTCUSDT-1m-2023-01.csv", "binance", 4096, 16384, 2, []string{"close"}},
	} {
		work := readFieldFloatWork(t, filepath.Join(dir, in.file), in.source, in.rows, []fieldWindow{{"holdout", in.start}}, in.fields)
		for _, w := range work {
			t.Run(w.name, func(t *testing.T) { compareResidualPatchHoldout(t, w, in.places) })
		}
	}
}

func compareResidualPatchHoldout(t *testing.T, w workload, places uint8) {
	t.Helper()
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, route := range []struct {
		name     string
		strategy columncodec.Strategy
	}{
		{"auto", columncodec.Auto}, {"binary32-decimal", columncodec.Binary32Decimal},
		{"binary32-rows", columncodec.Binary32Rows}, {"tick-repairs", columncodec.TickRepairs},
	} {
		opts := columncodec.Options{Strategy: route.strategy, Decimal: true, Places: places, TileRows: 512}
		columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchInterleaved)
		columncodec.TakeResidualPatchProbeStats()
		before := reviewColumnCodec(route.name, floatColumn, opts)
		base := measureZstdCooperation(t, before, w, stamps, filepath.Join(dir, route.name+".tsb"))
		stats := columncodec.TakeResidualPatchProbeStats()
		split := base
		if stats.Patches != 0 {
			columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchGaps)
			name := route.name + "-separate-gaps"
			after := reviewColumnCodec(name, floatColumn, opts)
			split = measureZstdCooperation(t, after, w, stamps, filepath.Join(dir, name+".tsb"))
			if changed := columncodec.TakeResidualPatchProbeStats(); changed != stats {
				t.Fatalf("patch geometry changed for %s: original %+v, split %+v", route.name, stats, changed)
			}
		}
		t.Logf("PATCH_HOLDOUT %s %s %d %d %d %.2f %.2f", w.name, route.name,
			stats.Patches, base.diskBytes, split.diskBytes, base.totalCost, split.totalCost)
	}
	columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchInterleaved)
}
