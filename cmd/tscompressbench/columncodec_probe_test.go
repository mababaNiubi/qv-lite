package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// TestColumnCodecBlockFile compares the review package with current column
// encoders under the same outer Zstd implementation and disk readback.
func TestColumnCodecBlockFile(t *testing.T) {
	if os.Getenv("QV_COLUMN_CODEC_PROBE") != "1" {
		t.Skip("set QV_COLUMN_CODEC_PROBE=1 to compare the columncodec package")
	}
	seed := uint64(42)
	if value := os.Getenv("QV_LAYERED_PROBE_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	const blocks = 3
	t.Logf("seed=%d blocks=%d costs=%s", seed, blocks, cooperativeTimingUnit)
	for _, rows := range []int{4097, 16384} {
		work := applicationWorkloads(rows, blocks, seed, func(string) bool { return true })
		work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
		work = append(work, frontTailRegimeWorkload(rows, blocks, seed))
		for _, w := range work {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				options := columncodec.Options{}
				baselinePrecision := -1
				if places, ok := layeredFixturePrecision[w.name]; ok {
					options.Decimal, options.Places = true, places
					baselinePrecision = int(places)
				}
				switch w.name {
				case "app_grid_active_power":
					options.Decimal = true
				case "mixed_precision", "changing_regimes":
					options.Decimal, options.Places = true, 3
				}
				kind := w.blocks[0].kind
				current := layeredCurrent(kind, rows, baselinePrecision)
				if w.blocks[0].valid != nil {
					current = layeredWithNulls(current, kind)
				}
				calibrated := options
				// These are explicit policies from earlier tests, not an
				// automatic assignment based on a business name in the codec.
				switch w.name {
				case "app_grid_voltage_waveform", "app_grid_current_waveform":
					calibrated.Strategy, calibrated.Period = columncodec.Periodic, 64
				case "app_sine_periodic":
					calibrated.Strategy, calibrated.Period = columncodec.Periodic, 173
				case "sparse_spikes":
					calibrated.Strategy = columncodec.SparseSpikes
				case "mixed_precision", "app_grid_active_power":
					calibrated.Strategy = columncodec.IntegerTicks
				case "white_noise":
					calibrated.Strategy = columncodec.BytePlanes
				case "app_hvac_mode_id", "app_hvac_mode_label", "app_hvac_mode_bounce", "app_alarm_bursts":
					calibrated.TileRows = 4096
				}
				codecs := []floatProbeCodec{current, reviewColumnCodec("columncodec-auto", kind, options)}
				if calibrated != options {
					codecs = append(codecs, reviewColumnCodec("columncodec-profile", kind, calibrated))
				}
				stamps, _, err := floatProbeTimes(w)
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				for _, codec := range codecs {
					measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
				}
			})
		}
	}
}

func reviewColumnCodec(name string, kind columnType, options columncodec.Options) floatProbeCodec {
	encoder := new(columncodec.Encoder)
	var buf []byte
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		var valueKind columncodec.Kind
		switch kind {
		case floatColumn:
			valueKind = columncodec.Float64
		case integerColumn:
			valueKind = columncodec.Int64
		case boolColumn:
			valueKind = columncodec.Bool
		case stringColumn:
			valueKind = columncodec.String
		}
		var err error
		buf, err = encoder.Append(buf[:0], columncodec.Column{Kind: valueKind,
			Words: f.words, Text: f.text, Valid: f.valid}, options)
		return buf, err
	}, decode: func(encoded []byte, rows int) (column, error) {
		got, err := columncodec.Decode(encoded)
		if err != nil {
			return column{}, err
		}
		var actual columnType
		switch got.Kind {
		case columncodec.Float64:
			actual = floatColumn
		case columncodec.Int64:
			actual = integerColumn
		case columncodec.Bool:
			actual = boolColumn
		case columncodec.String:
			actual = stringColumn
		}
		if got.Rows() != rows || actual != kind {
			return column{}, errBlock
		}
		return column{kind: actual, words: got.Words, text: got.Text, valid: got.Valid}, nil
	}}
}
