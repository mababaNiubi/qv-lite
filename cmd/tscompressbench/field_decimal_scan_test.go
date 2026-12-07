package main

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Use historical windows and fixed scales. Compare the same three strategies
// for each series so the test measures changes in the encoder, not a new selector.
func TestFieldDecimalScanCost(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the public inputs")
	}
	for _, input := range []struct {
		file, source string
		rows, first  int
		places       uint8
		fields       []string
	}{
		{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, 0, 2, []string{"gage_height_ft", "discharge_cfs"}},
		{"41001h2023.csv", "ndbc41001", 4096, 32768, 1, []string{"sea_surface_temperature", "wind_spd", "air_pressure"}},
		{"energydata_complete.csv", "appliances", 1536, 12288, 3, []string{"RH_1", "T6"}},
		{"ambient_temperature_system_failure.csv", "nab-ambient", 1536, 0, 3, []string{"value"}},
		{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 1536, 8192, 3, []string{"value"}},
		{"ETTm2.csv", "ett2", 4096, 60000, 3, []string{"LULL", "HUFL"}},
		{"BTCUSDT-1m-2023-01.csv", "binance", 4096, 28_800, 2, []string{"close"}},
	} {
		work := readFieldFloatWork(t, filepath.Join(dir, input.file), input.source, input.rows, []fieldWindow{{"fixed", input.first}}, input.fields)
		for _, w := range work {
			t.Run(w.name, func(t *testing.T) { measureFieldDecimalScan(t, w, input.places) })
		}
	}
}

func measureFieldDecimalScan(t *testing.T, w workload, places uint8) {
	t.Helper()
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, route := range []struct {
		name     string
		strategy columncodec.Strategy
	}{{"auto", columncodec.Auto}, {"tick-repairs", columncodec.TickRepairs}, {"binary32-decimal", columncodec.Binary32Decimal}} {
		codec := reviewColumnCodec(route.name, floatColumn, columncodec.Options{
			Strategy: route.strategy, Decimal: true, Places: places, TileRows: 512,
		})
		h := sha256.New()
		var size [8]byte
		for _, f := range w.blocks {
			payload, err := codec.encode(f)
			if err != nil {
				t.Fatal(err)
			}
			binary.LittleEndian.PutUint64(size[:], uint64(len(payload)))
			h.Write(size[:])
			h.Write(payload)
		}
		encode := measureCooperativeCost(t, len(w.blocks)*w.blocks[0].rows(), func() error {
			for _, f := range w.blocks {
				if _, err := codec.encode(f); err != nil {
					return err
				}
			}
			return nil
		})
		t.Logf("DECIMAL_SCAN %s %s %x %.2f %s", w.name, route.name, h.Sum(nil), encode, cooperativeTimingUnit)
		measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, route.name+".tsb"))
	}
}
