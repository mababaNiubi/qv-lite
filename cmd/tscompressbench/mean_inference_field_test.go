package main

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// The previous research encoder is supplied only by its historical build tag.
// All other routes use the normal columncodec API and standard BlockFile.
var historicalMeanCodec func(uint8) floatProbeCodec
var dictionaryMeanCodec func(uint8) floatProbeCodec
var inspectMeanMultipliers func([]byte) (map[uint64]int, error)

func TestMeanInferenceFiles(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the cached field data")
	}
	read := func(file, source string, rows int, windows []fieldWindow, fields ...string) []workload {
		return readFieldFloatWork(t, filepath.Join(dir, file), source, rows, windows, fields)
	}
	test := func(w workload, p uint8, count int, repeat bool) {
		t.Run(w.name, func(t *testing.T) { compareMeanFiles(t, w, p, count, repeat) })
	}
	// Existing decision failures plus two unused residential intervals from
	// the prior mean study. Compare at the same tile boundaries for each file.
	for _, w := range read("energydata_complete.csv", "appliances", 512, []fieldWindow{
		{"new-a", 2048}, {"new-b", 11264}, {"previous", 12288}},
		"RH_1", "T6", "T_out", "RH_5", "T4", "RH_2", "T3") {
		test(w, 3, 0, w.name == "appliances-T6-new-b")
	}
	for _, w := range read("energydata_complete.csv", "appliances", 1536, []fieldWindow{{"matched", 12288}},
		"RH_1", "T6", "T_out", "RH_5", "T4") {
		test(w, 3, 0, false)
	}
	for _, w := range read("energydata_complete.csv", "appliances", 512, []fieldWindow{{"final", 7168}}, "RH_6", "T8") {
		test(w, 3, 0, false)
	}
	// Fixed before running the selector. Outputs use actual valid samples,
	// source order and the original timestamp of the last reading.
	for _, w := range read("household_power_consumption.txt", "power", 15360, []fieldWindow{
		{"new-a", 45000}, {"previous-a", 300000}, {"final-a", 575000}, {"previous-b", 800000}, {"new-b", 1050000},
		{"previous-c", 1200000}, {"new-c", 1700000}, {"final-b", 1950000}}, "Global_active_power") {
		mean, _ := makeInferenceMeans(w, 15, nil)
		test(mean, 3, 15, w.name == "power-Global_active_power-new-b")
		if w.name == "power-Global_active_power-new-c" {
			for _, blockwise := range []bool{true, false} {
				m, _ := makeInferenceMeans(w, 15, func(block, row int) int {
					if blockwise && block == 1 || !blockwise && (row/128)%2 == 1 {
						return 7
					}
					return 15
				})
				m.name += fmt.Sprintf("-15-to-7-blockwise-%t", blockwise)
				test(m, 3, 15, false)
			}
		}
	}
	for _, in := range []struct{ width, perBlock, start int }{{21, 512, 0}, {60, 192, 21504}} {
		w := read("BTCUSDT-1m-2023-01.csv", "binance", in.width*in.perBlock, []fieldWindow{{"new", in.start}}, "close")[0]
		mean, _ := makeInferenceMeans(w, in.width, nil)
		test(mean, 2, in.width, in.width == 21)
	}
	// Controls keep the original values, including the precision of the
	// upstream representation and any nulls.
	for _, in := range []struct {
		file, source, field string
		start               int
		places              uint8
	}{
		{"energydata_complete.csv", "appliances", "rv1", 2048, 3},
		{"ETTm2.csv", "ett2", "HUFL", 22000, 3},
		{"46042h2023.csv", "ndbc46042", "wind_spd", 12000, 1},
		{"usgs-01646500-2023-jan-apr.csv", "usgs", "gage_height_ft", 2048, 2},
		{"ambient_temperature_system_failure.csv", "nab-ambient", "value", 2000, 3},
		{"BTCUSDT-1m-2023-01.csv", "binance", "close", 24000, 2},
	} {
		w := read(in.file, in.source, 512, []fieldWindow{{"raw", in.start}}, in.field)[0]
		test(w, in.places, 0, false)
	}
}

func makeInferenceMeans(w workload, width int, contributors func(block, row int) int) (workload, []int) {
	out := workload{name: fmt.Sprintf("%s-mean%d", w.name, width)}
	counts := make([]int, width+1)
	for b, f := range w.blocks {
		c := (column{kind: floatColumn}).resize(f.rows() / width)
		c.valid = make([]byte, (c.rows()+7)/8)
		times := make([]int64, c.rows())
		for row := range c.words {
			limit := width
			if contributors != nil {
				limit = contributors(b, row)
			}
			n := 0
			var sum float64
			for i := row * width; i < row*width+limit; i++ {
				if f.isValid(i) {
					n++
					sum += math.Float64frombits(f.words[i])
				}
			}
			counts[n]++
			if n != 0 {
				c.words[row] = math.Float64bits(sum / float64(n))
				c.valid[row/8] |= 1 << (row % 8)
			}
			times[row] = f.times[(row+1)*width-1]
		}
		block := prepare(c)
		block.times = times
		out.blocks = append(out.blocks, block)
	}
	return out, counts
}

func compareMeanFiles(t *testing.T, w workload, p uint8, count int, repeat bool) {
	t.Helper()
	route := func(name string, n int) floatProbeCodec {
		return reviewColumnCodec(name, floatColumn, columncodec.Options{Strategy: columncodec.TickRepairs, Decimal: true, Places: p, TileRows: 512, MeanSamples: n})
	}
	baseline := route("decimal", 0)
	codecs := []floatProbeCodec{baseline}
	if historicalMeanCodec != nil {
		codecs = append(codecs, historicalMeanCodec(p))
	}
	if dictionaryMeanCodec != nil {
		codecs = append(codecs, dictionaryMeanCodec(p))
	}
	codecs = append(codecs, route("infer", columncodec.InferMeanSamples))
	if count > 0 {
		codecs = append(codecs, route("known", count))
	}
	if count == 15 {
		codecs = append(codecs, route("hint7", 7))
	}
	xdmi := layeredWithNulls(layeredCurrent(floatColumn, w.blocks[0].rows(), -1), floatColumn)
	xdmi.name = "xdmi"
	codecs = append(codecs, xdmi)
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	var old [][]byte
	for _, f := range w.blocks {
		b, err := baseline.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		old = append(old, bytes.Clone(b))
	}
	type run struct {
		size                     int64
		changed                  int
		together, encode, decode []float64
	}
	runs := make([]run, len(codecs))
	rounds := 1
	if repeat {
		rounds = 4
	}
	rows := len(w.blocks) * w.blocks[0].rows()
	for turn := range rounds {
		for j := range codecs {
			i := j
			if turn%2 == 1 {
				i = len(codecs) - 1 - j
			}
			codec := codecs[i]
			r := &runs[i]
			result := measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, fmt.Sprintf("%d-%s.tsb", turn, codec.name)))
			if turn > 0 && result.diskBytes != r.size {
				t.Fatal("size changed across repeated writes")
			}
			r.size = result.diskBytes
			r.together = append(r.together, result.totalCost)
			enc := measureCooperativeCost(t, rows, func() error {
				for _, f := range w.blocks {
					if _, err := codec.encode(f); err != nil {
						return err
					}
				}
				return nil
			})
			r.encode = append(r.encode, enc)
			var encoded [][]byte
			multipliers := make(map[uint64]int)
			for k, f := range w.blocks {
				b, err := codec.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				encoded = append(encoded, bytes.Clone(b))
				if turn == 0 && !bytes.Equal(old[k], b) {
					r.changed++
				}
				if turn == 0 && inspectMeanMultipliers != nil && (codec.name == "infer" || codec.name == "known" || codec.name == "dictionary-cost") {
					ms, err := inspectMeanMultipliers(b)
					if err != nil {
						t.Fatal(err)
					}
					for m, n := range ms {
						multipliers[m] += n
					}
				}
			}
			if len(multipliers) > 0 {
				t.Logf("MEAN_MULTIPLIERS %s %s %v", w.name, codec.name, multipliers)
			}
			dec := measureCooperativeCost(t, rows, func() error {
				for k, b := range encoded {
					got, err := codec.decode(b, w.blocks[k].rows())
					if err != nil {
						return err
					}
					if got.rows() != w.blocks[k].rows() {
						return errBlock
					}
				}
				return nil
			})
			r.decode = append(r.decode, dec)
		}
	}
	median := func(x []float64) float64 { slices.Sort(x); return (x[(len(x)-1)/2] + x[len(x)/2]) / 2 }
	for i, r := range runs {
		t.Logf("MEAN_FIELD %s %s %d %d %d %.2f %.2f %.2f %d", w.name, codecs[i].name, rows, r.size, r.changed, median(r.encode), median(r.together), median(r.decode), rounds)
	}
}
