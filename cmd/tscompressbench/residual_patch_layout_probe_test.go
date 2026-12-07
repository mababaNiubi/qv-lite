//go:build qv_residual_patch_probe

package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func TestResidualPatchLayout(t *testing.T) {
	t.Run("decoder-bounds", testResidualPatchDecoderBounds)
	for _, regular := range []bool{true, false} {
		w := residualGapControl(regular)
		t.Run(w.name, func(t *testing.T) {
			stats := measureResidualPatchLayout(t, w, columncodec.Options{Decimal: true, TileRows: 512})
			if stats.Groups != 16 || stats.Patches != 16*16 {
				t.Fatalf("control bypassed the patch stream: %+v", stats)
			}
		})
	}

	appScales := map[string]uint8{
		"app_grid_frequency_noisy": 3, "app_grid_current_waveform": 3, "app_grid_voltage_waveform": 1,
		"app_grid_active_power": 0, "app_temperature_clean": 1, "app_sine_noisy": 3,
	}
	for _, w := range applicationWorkloads(4096, 2, 137, func(name string) bool {
		_, ok := appScales[name]
		return ok
	}) {
		t.Run(w.name, func(t *testing.T) {
			measureResidualPatchLayout(t, w, columncodec.Options{Decimal: true, Places: appScales[w.name], TileRows: 512})
		})
	}

	t.Run("field", func(t *testing.T) {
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
			{"usgs-01646500-2023-jan-apr.csv", "usgs", 2048, 4096, 2, []string{"gage_height_ft", "discharge_cfs"}},
			{"41001h2023.csv", "ndbc41001", 4096, 32768, 1, []string{"sea_surface_temperature", "wind_spd", "air_pressure"}},
			{"46042h2023.csv", "ndbc46042", 4096, 0, 1, []string{"sea_surface_temperature", "wind_spd", "air_pressure"}},
			{"energydata_complete.csv", "appliances", 4096, 8192, 3, []string{"RH_1", "T6"}},
			{"ambient_temperature_system_failure.csv", "nab-ambient", 1536, 0, 3, []string{"value"}},
			{"cpu_utilization_asg_misconfiguration.csv", "nab-cpu", 1536, 8192, 3, []string{"value"}},
			{"ETTm2.csv", "ett2", 4096, 60000, 3, []string{"LULL", "HUFL"}},
			{"household_power_consumption.txt", "power", 4096, 500000, 2, []string{"Voltage", "Global_intensity"}},
			{"BTCUSDT-1m-2023-01.csv", "binance", 4096, 28800, 2, []string{"close"}},
		} {
			work := readFieldFloatWork(t, filepath.Join(dir, in.file), in.source, in.rows, []fieldWindow{{"fixed", in.start}}, in.fields)
			for _, w := range work {
				t.Run(w.name, func(t *testing.T) {
					measureResidualPatchLayout(t, w, columncodec.Options{Decimal: true, Places: in.places, TileRows: 512})
				})
			}
		}
	})
}

func testResidualPatchDecoderBounds(t *testing.T) {
	input := columncodec.Column{Kind: columncodec.Float64, Words: residualGapControl(true).blocks[0].words[:512]}
	opts := columncodec.Options{Decimal: true, TileRows: 512}
	defer columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchInterleaved)
	for _, layout := range []byte{columncodec.ResidualPatchSeparate, columncodec.ResidualPatchGaps} {
		columncodec.SetResidualPatchProbeLayout(layout)
		data, err := columncodec.Encode(input, opts)
		if err != nil {
			t.Fatal(err)
		}
		columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchInterleaved)
		columncodec.TakeResidualPatchProbeStats()
		got, err := columncodec.Decode(data)
		if err != nil || !slices.Equal(input.Words, got.Words) {
			t.Fatalf("layout %#x failed exact decoding: %v", layout, err)
		}
		stats := columncodec.TakeResidualPatchProbeStats()
		if stats.Groups != 1 || stats.Patches != 16 || stats.Bytes != 48 {
			t.Fatalf("expected sixteen two-byte positions and one-byte high parts, got %+v", stats)
		}
		patchEnd := len(data) - stats.TrailingBytes
		positionStart := patchEnd - stats.Bytes
		badPosition := slices.Clone(data)
		binary.LittleEndian.PutUint16(badPosition[positionStart:], uint16(len(input.Words)+1))
		if _, err := columncodec.Decode(badPosition); !errors.Is(err, columncodec.ErrFormat) {
			t.Fatalf("layout %#x accepted a patch past the tile", layout)
		}
		if layout == columncodec.ResidualPatchGaps {
			badGap := slices.Clone(data)
			binary.LittleEndian.PutUint16(badGap[positionStart:], 0)
			if _, err := columncodec.Decode(badGap); !errors.Is(err, columncodec.ErrFormat) {
				t.Fatal("accepted a zero row gap")
			}
		}
		badHigh := slices.Clone(data)
		badHigh[patchEnd-1] = 0
		if _, err := columncodec.Decode(badHigh); !errors.Is(err, columncodec.ErrFormat) {
			t.Fatalf("layout %#x accepted a zero high part", layout)
		}
		if _, err := columncodec.Decode(data[:patchEnd-1]); !errors.Is(err, columncodec.ErrFormat) {
			t.Fatalf("layout %#x accepted a truncated high part", layout)
		}
	}
}

// Keep the ordinary low bytes, the patch count and the ordered high values
// fixed. Move only the positions so the effect of repeatable gaps is visible.
func residualGapControl(regular bool) workload {
	const tileRows, tilesPerBlock = 512, 8
	name := "wide-residuals-irregular-gaps"
	if regular {
		name = "wide-residuals-regular-gaps"
	}
	w := workload{name: name}
	low := rand.New(rand.NewPCG(137, 42))
	positions := rand.New(rand.NewPCG(809, 53))
	for range 2 {
		c := (column{kind: floatColumn}).resize(tileRows * tilesPerBlock)
		var value int64
		for start := 0; start < len(c.words); start += tileRows {
			var marked [tileRows]bool
			for j, pos := range positions.Perm(tileRows - 1)[:16] {
				if regular {
					pos = 8 + 31*j
				}
				marked[pos+1] = true
			}
			patch := 0
			for i := range tileRows {
				word := uint64(low.IntN(256))
				if marked[i] {
					word |= uint64(3+patch%4) << 8
					patch++
				}
				value += int64((word >> 1) ^ -(word & 1))
				c.words[start+i] = math.Float64bits(float64(value))
			}
		}
		w.blocks = append(w.blocks, prepare(c))
	}
	return w
}

func measureResidualPatchLayout(t *testing.T, w workload, opts columncodec.Options) columncodec.ResidualPatchProbeStats {
	t.Helper()
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	baselineSizes := make([]int, len(w.blocks))
	baselineHashes := make([][sha256.Size]byte, len(w.blocks))
	var baseline columncodec.ResidualPatchProbeStats
	for trial, layout := range []struct {
		name string
		code byte
	}{
		{"interleaved", columncodec.ResidualPatchInterleaved},
		{"separate", columncodec.ResidualPatchSeparate},
		{"separate-gaps", columncodec.ResidualPatchGaps},
	} {
		codec := reviewColumnCodec(layout.name, w.blocks[0].kind, opts)
		columncodec.TakeResidualPatchProbeStats()
		var stageBytes int
		for i, f := range w.blocks {
			columncodec.SetResidualPatchProbeLayout(layout.code)
			payload, err := codec.encode(f)
			if err != nil {
				t.Fatal(err)
			}
			stageBytes += len(payload)
			hash := sha256.Sum256(payload)
			if trial == 0 {
				baselineSizes[i], baselineHashes[i] = len(payload), hash
			} else if len(payload) != baselineSizes[i] || (baseline.Patches == 0 && hash != baselineHashes[i]) {
				t.Fatal("candidate changed the size or altered a stream without patches")
			}
			// The tag must be sufficient even when the encoder is back in its
			// original mode. Decoding never consults the experimental option.
			columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchInterleaved)
			if _, err := codec.decode(payload, f.rows()); err != nil {
				t.Fatal(err)
			}
		}
		stats := columncodec.TakeResidualPatchProbeStats()
		if trial == 0 {
			baseline = stats
		} else if stats != baseline {
			t.Fatalf("patch counts or bytes changed: before %+v, after %+v", baseline, stats)
		}
		t.Logf("RESIDUAL_PATCH %s %s groups=%d patches=%d patch_bytes=%d value_bytes=%d", w.name, layout.name, stats.Groups, stats.Patches, stats.Bytes, stageBytes)
		if stats.Patches > 0 {
			columncodec.SetResidualPatchProbeLayout(layout.code)
			measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, layout.name+".tsb"))
		}
	}
	columncodec.SetResidualPatchProbeLayout(columncodec.ResidualPatchInterleaved)
	return baseline
}
