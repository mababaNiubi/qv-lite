package main

import (
	"math"
	"slices"
	"strings"
	"testing"
)

func TestApplicationSeriesDoesNotResetAtBlockBoundary(t *testing.T) {
	names := map[string]bool{"app_stock_price_ticks": true, "app_temperature_faults": true, "app_hvac_mode_id": true}
	selected := func(name string) bool { return names[name] }
	const rows = 2000
	whole := applicationWorkloads(rows*3, 1, 42, selected)
	split := applicationWorkloads(rows, 3, 42, selected)
	if len(whole) != len(names) || len(split) != len(whole) {
		t.Fatal("missing application profiles")
	}
	for i, w := range whole {
		want := w.blocks[0]
		for j, got := range split[i].blocks {
			start := j * rows
			if !slices.Equal(want.words[start:start+rows], got.words) {
				t.Fatalf("%s reset its signal or random stream at block %d", w.name, j)
			}
			for k := 0; k < rows; k++ {
				if want.isValid(start+k) != got.isValid(k) {
					t.Fatalf("%s changed its missing samples at block %d", w.name, j)
				}
			}
		}
	}
}

func TestStockPriceRepresentations(t *testing.T) {
	w := applicationWorkloads(5000, 1, 42, func(name string) bool { return strings.HasPrefix(name, "app_stock_") })
	if len(w) != 3 {
		t.Fatal("missing stock price profiles")
	}
	ticks, prices, quotes := w[0].blocks[0].words, w[1].blocks[0].words, w[2].blocks[0].words
	changed := false
	for i, tick := range ticks {
		if prices[i] != math.Float64bits(float64(tick)/100) {
			t.Fatalf("row %d: integer and float price profiles diverged", i)
		}
		delta := math.Abs(math.Float64frombits(prices[i]) - math.Float64frombits(quotes[i]))
		if delta > 0.020000001 {
			t.Fatalf("row %d: noise exceeds the price tick bound", i)
		}
		changed = changed || delta != 0
	}
	if !changed {
		t.Fatal("quote measurements did not contain bid-ask noise")
	}
}

func TestGridTelemetryUsesSameLoadSeries(t *testing.T) {
	w := applicationWorkloads(6000, 1, 42, func(name string) bool {
		return name == "app_grid_voltage_rms" || name == "app_grid_current_rms" ||
			name == "app_grid_active_power" || name == "app_grid_energy_counter"
	})
	if len(w) != 4 {
		t.Fatal("missing grid telemetry profiles")
	}
	voltage, current, active, energy := w[0].blocks[0].words, w[1].blocks[0].words, w[2].blocks[0].words, w[3].blocks[0].words
	var wattSeconds int64
	var imported, exported, sag bool
	for i, word := range active {
		power := math.Float64frombits(word)
		v, a := math.Float64frombits(voltage[i]), math.Float64frombits(current[i])
		if a < 0 || v*a+3 < math.Abs(power) {
			t.Fatalf("row %d: apparent power is inconsistent with active power", i)
		}
		wattSeconds += max(0, int64(power))
		if energy[i] != uint64(wattSeconds/3600) {
			t.Fatalf("row %d: energy meter differs from integrated import", i)
		}
		imported = imported || power > 0
		exported = exported || power < 0
		sag = sag || v < 200
	}
	if !imported || !exported || !sag {
		t.Fatal("grid series missed an import/export transition or a voltage sag")
	}
}
