package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Compare the default and explicit group lengths using the same values,
// time encoding, and physical Zstd frames.
func TestSlowSeriesBlockFile(t *testing.T) {
	if os.Getenv("QV_SLOW_SERIES_PROBE") != "1" {
		t.Skip("set QV_SLOW_SERIES_PROBE=1 to run the slow-series comparison")
	}
	seed := uint64(42)
	if value := os.Getenv("QV_LAYERED_PROBE_SEED"); value != "" {
		var err error
		if seed, err = strconv.ParseUint(value, 10, 64); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("seed=%d costs=%s", seed, cooperativeTimingUnit)
	for _, rows := range []int{127, 4097, 16384} {
		work := applicationWorkloads(rows, 3, seed, func(name string) bool {
			switch name {
			case "app_temperature_clean", "app_grid_energy_counter", "app_temperature_noisy",
				"app_stock_price_ticks", "app_grid_frequency_noisy", "app_hvac_mode_id":
				return true
			default:
				return false
			}
		})
		for _, w := range work {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				options := columncodec.Options{}
				precision := -1
				if places, ok := layeredFixturePrecision[w.name]; ok {
					options.Decimal, options.Places, precision = true, places, int(places)
				}
				var pairs, unchanged, stepOne, stepTwo, other int
				for _, f := range w.blocks {
					for i, word := range f.words[1:] {
						pairs++
						switch word - f.words[i] {
						case 0:
							unchanged++
						case 1:
							stepOne++
						case 2:
							stepTwo++
						default:
							other++
						}
					}
				}
				t.Logf("SLOW_PROFILE %s %d pairs=%d unchanged=%d step1=%d step2=%d other=%d", w.name, rows,
					pairs, unchanged, stepOne, stepTwo, other)
				stamps, _, err := floatProbeTimes(w)
				if err != nil {
					t.Fatal(err)
				}
				kind := w.blocks[0].kind
				codecs := []floatProbeCodec{
					layeredCurrent(kind, rows, precision),
					reviewColumnCodec("columncodec-auto", kind, options),
				}
				for _, n := range []int{512, 4096} {
					options.TileRows = n
					codecs = append(codecs, reviewColumnCodec(fmt.Sprintf("columncodec-%d", n), kind, options))
				}
				dir := t.TempDir()
				for _, codec := range codecs {
					measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
				}
			})
		}
	}
}
