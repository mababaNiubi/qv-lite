package main

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func TestFieldColumnCodecFallbacks(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI and ETT CSV directory")
	}
	uciPower := readFieldFloatWork(t, filepath.Join(dir, "household_power_consumption.txt"), "power", fieldTileRows,
		[]fieldWindow{{"holdout", 1_000_000}}, []string{"Global_active_power", "Voltage"})
	uciAppliances := readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", 1536,
		[]fieldWindow{{"holdout", 2 * fieldTileRows}}, []string{"T1", "RH_1", "T6"})
	work := append(uciPower, uciAppliances...)
	// The first station motivated the binary32 reference. The second
	// station and the two later periods use the same encoder and bounds.
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm1.csv"), "ett1", fieldTileRows,
		[]fieldWindow{{"early", 0}, {"late", 32_768}}, []string{"HUFL", "OT"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", fieldTileRows,
		[]fieldWindow{{"early", 0}, {"late", 32_768}}, []string{"HUFL", "OT"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			_, _, _, grid := fieldGridCounts(w)
			logFieldBinary32Profile(t, w, grid)
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			rows := w.blocks[0].rows()
			baseline := layeredCurrent(floatColumn, rows, grid)
			if grid == -1 {
				baseline.name = "xdmi-lossless"
			} else {
				baseline.name = "xdmi-exact-grid"
			}
			scale := 3
			if grid >= 0 {
				scale = grid
			}
			codecs := []floatProbeCodec{baseline}
			for _, route := range []struct {
				name     string
				strategy columncodec.Strategy
			}{
				{"columncodec-auto", columncodec.Auto},
				{"columncodec-xor-rows", columncodec.XORRowFallback},
				{"columncodec-xor-widths", columncodec.XORWidthFallback},
				{"columncodec-binary32", columncodec.Binary32Fallback},
			} {
				codecs = append(codecs, reviewColumnCodec(route.name, floatColumn, columncodec.Options{
					Strategy: route.strategy, Decimal: true, Places: uint8(scale), TileRows: rows,
				}))
			}
			paths := t.TempDir()
			for _, codec := range codecs {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(paths, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

func logFieldBinary32Profile(t *testing.T, w workload, grid int) {
	t.Helper()
	var eligible, exact, oneStep, maxCode, present int
	for _, f := range w.blocks {
		for row, word := range f.words {
			if !f.isValid(row) {
				continue
			}
			present++
			base := float32(math.Float64frombits(word))
			if math.Float32bits(base)&0x7f800000 == 0x7f800000 {
				continue
			}
			delta := int64(word - math.Float64bits(float64(base)))
			code := tsdb.ZigZagEncode(delta)
			if delta == 0 {
				exact++
			}
			if delta >= -1 && delta <= 1 {
				oneStep++
			}
			if code <= math.MaxUint8 {
				eligible++
				maxCode = max(maxCode, int(code))
			}
		}
	}
	t.Logf("FLOAT_REPRESENTATION %s present=%d exact_decimal_scale=%d exact_binary32=%d within_one_step=%d byte_corrections=%d max_byte_correction=%d",
		w.name, present, grid, exact, oneStep, eligible, maxCode)
}
