package main

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func TestFieldBinary32Decimal(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the NDBC CSV directory")
	}
	// NDBC's published reporting format gives these fields one decimal
	// place. Hold out a second season before measuring the integer layout.
	work := readFieldFloatWork(t, filepath.Join(dir, "41001h2023.csv"), "ndbc41001", fieldTileRows,
		[]fieldWindow{{"reference", 0}, {"holdout", 32_768}}, []string{"sea_surface_temperature", "air_pressure", "wind_spd"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "46042h2023.csv"), "ndbc46042", fieldTileRows,
		[]fieldWindow{{"second-station", 0}}, []string{"sea_surface_temperature", "air_pressure", "wind_spd"})...)
	for _, w := range work {
		var present, exact, nearSteps, neighbors int
		for _, f := range w.blocks {
			var previous float64
			for i, word := range f.words {
				if !f.isValid(i) {
					continue
				}
				present++
				tick := math.Round(math.Float64frombits(word) * 10)
				if math.Float64bits(float64(float32(tick/10))) == word {
					exact++
				}
				if i > 0 && f.isValid(i-1) {
					neighbors++
					if math.Abs(tick-previous) <= 1 {
						nearSteps++
					}
				}
				previous = tick
			}
		}
		t.Logf("BINARY32_DECIMAL %s restored=%d/%d adjacent_steps_le_one=%d/%d", w.name, exact, present, nearSteps, neighbors)
	}
	testFieldBinary32RoutesAtScale(t, work, []fieldBinary32Route{
		{"columncodec-auto-512", columncodec.Auto, 512},
		{"binary32-raw-rows-512", columncodec.Binary32Rows, 512},
		{"binary32-decimal-512", columncodec.Binary32Decimal, 512},
	}, 1, true)
}

func TestFieldBinary32NarrowRows(t *testing.T) {
	testFieldBinary32Reduction(t, fieldBinary32Route{"binary32-narrow-rows-512", columncodec.Binary32NarrowRows, 512})
}

func TestFieldBinary32PrefixRows(t *testing.T) {
	testFieldBinary32Reduction(t, fieldBinary32Route{"binary32-prefix-rows-512", columncodec.Binary32PrefixRows, 512})
}

func testFieldBinary32Reduction(t *testing.T, candidate fieldBinary32Route) {
	t.Helper()
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the ETT and NDBC CSV directory")
	}
	fields := []string{"HUFL", "OT"}
	// Keep one previously measured interval and one earlier interval that the
	// row layout did not see. Fix all windows and fields before measuring Zstd.
	windows := []fieldWindow{{"unseen", 16_384}, {"reference", 60_000}}
	work := readFieldFloatWork(t, filepath.Join(dir, "ETTm1.csv"), "ett1", fieldTileRows, windows, fields)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", fieldTileRows, windows, fields)...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "41001h2023.csv"), "ndbc41001", fieldTileRows,
		[]fieldWindow{{"independent", 0}}, []string{"sea_surface_temperature", "air_pressure", "wind_spd"})...)

	rawRoute := fieldBinary32Route{"binary32-raw-rows-512", columncodec.Binary32Rows, candidate.tileRows}
	var changed []workload
	for _, w := range work {
		_, _, _, grid := fieldGridCounts(w)
		if grid < 0 {
			grid = 3
		}
		opts := columncodec.Options{Strategy: rawRoute.strategy, Decimal: true, Places: uint8(grid), TileRows: candidate.tileRows}
		raw := layeredWithNulls(reviewColumnCodec(rawRoute.name, floatColumn, opts), floatColumn)
		opts.Strategy = candidate.strategy
		narrow := layeredWithNulls(reviewColumnCodec(candidate.name, floatColumn, opts), floatColumn)
		var rawBytes, narrowBytes, changedBlocks int
		for _, f := range w.blocks {
			before, err := raw.encode(f)
			if err != nil {
				t.Fatal(err)
			}
			after, err := narrow.encode(f)
			if err != nil {
				t.Fatal(err)
			}
			if len(after) > len(before) {
				t.Fatalf("%s increased the first-stage size from %d to %d", w.name, len(before), len(after))
			}
			rawBytes += len(before)
			narrowBytes += len(after)
			if !bytes.Equal(before, after) {
				changedBlocks++
			}
		}
		t.Logf("NARROW_SCREEN %s stage_before=%d stage_after=%d changed_blocks=%d/%d", w.name, rawBytes, narrowBytes, changedBlocks, len(w.blocks))
		// Identical inputs generate identical files. Measure the unknown effect
		// of changed byte layouts only.
		if changedBlocks != 0 {
			changed = append(changed, w)
		}
	}
	testFieldBinary32Routes(t, changed, []fieldBinary32Route{rawRoute, candidate})
}
