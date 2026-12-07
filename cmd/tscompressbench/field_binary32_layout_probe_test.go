package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

type fieldBinary32Route struct {
	name     string
	strategy columncodec.Strategy
	tileRows int // Zero uses the logical block size.
}

func TestFieldBinary32Layouts(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI and ETT CSV directory")
	}
	// The first period contains a prior failure of the separated XOR
	// route. Keep the later period as an unseen contiguous interval.
	windows := []fieldWindow{{"reference", 32_768}, {"unseen", 49_152}}
	fields := []string{"HUFL", "OT"}
	work := readFieldFloatWork(t, filepath.Join(dir, "ETTm1.csv"), "ett1", fieldTileRows, windows, fields)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", fieldTileRows, windows, fields)...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "household_power_consumption.txt"), "power", fieldTileRows,
		[]fieldWindow{{"holdout", 1_000_000}}, []string{"Global_active_power"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", 1536,
		[]fieldWindow{{"holdout", 2 * fieldTileRows}}, []string{"RH_1", "T6"})...)
	testFieldBinary32Routes(t, work, []fieldBinary32Route{
		{"columncodec-auto", columncodec.Auto, 0},
		{"columncodec-xor-widths", columncodec.XORWidthFallback, 0},
		{"binary32-xor-split", columncodec.Binary32Fallback, 0},
		{"binary32-raw-split", columncodec.Binary32RawSplit, 0},
		{"binary32-raw-rows", columncodec.Binary32Rows, 0},
	})
}

func TestFieldBinary32BoundedTiles(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the ETT CSV directory")
	}
	// A different contiguous period tests whether shorter tiles preserve the
	// layout gain. File records and physical frames are unchanged.
	windows := []fieldWindow{{"bounded", 60_000}}
	fields := []string{"HUFL", "OT"}
	work := readFieldFloatWork(t, filepath.Join(dir, "ETTm1.csv"), "ett1", fieldTileRows, windows, fields)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", fieldTileRows, windows, fields)...)
	testFieldBinary32Routes(t, work, []fieldBinary32Route{
		{"columncodec-auto-512", columncodec.Auto, 512},
		{"binary32-raw-rows-512", columncodec.Binary32Rows, 512},
		{"binary32-raw-rows-4096", columncodec.Binary32Rows, fieldTileRows},
	})
}

func testFieldBinary32Routes(t *testing.T, work []workload, routes []fieldBinary32Route) {
	t.Helper()
	testFieldBinary32RoutesAtScale(t, work, routes, -1, false)
}

func testFieldBinary32RoutesAtScale(t *testing.T, work []workload, routes []fieldBinary32Route, places int, includeXDMI bool) {
	t.Helper()
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			_, _, _, grid := fieldGridCounts(w)
			logFieldBinary32Profile(t, w, grid)
			logFieldValueRepetitions(t, w)
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			scale := 3
			if grid >= 0 {
				scale = grid
			}
			if places >= 0 {
				scale = places
			}
			diskDir := t.TempDir()
			measure := func(codec floatProbeCodec) {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(diskDir, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
			if includeXDMI {
				codec := layeredCurrent(floatColumn, w.blocks[0].rows(), -1)
				codec.name = "current-xdmi-lossless"
				measure(codec)
			}
			for _, route := range routes {
				rows := route.tileRows
				if rows == 0 {
					rows = w.blocks[0].rows()
				}
				opts := columncodec.Options{Strategy: route.strategy, Decimal: true, Places: uint8(scale), TileRows: rows}
				measure(reviewColumnCodec(route.name, floatColumn, opts))
			}
		})
	}
}

func logFieldValueRepetitions(t *testing.T, w workload) {
	t.Helper()
	seen := make(map[uint64]struct{})
	var count, adjacent int
	for _, f := range w.blocks {
		for row, word := range f.words {
			if !f.isValid(row) {
				continue
			}
			count++
			seen[word] = struct{}{}
			if row > 0 && f.isValid(row-1) && word == f.words[row-1] {
				adjacent++
			}
		}
	}
	t.Logf("FIELD_REPETITIONS %s present=%d distinct=%d adjacent_repeats=%d", w.name, count, len(seen), adjacent)
}
