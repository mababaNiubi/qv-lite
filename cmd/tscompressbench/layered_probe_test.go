package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

const layeredTileRows = 512

var layeredFixturePrecision = map[string]uint8{
	"app_temperature_clean": 1, "app_temperature_noisy": 1, "app_temperature_faults": 1,
	"app_stock_price_float": 2, "app_stock_quote_bounce": 2,
	"app_trend_clean": 3, "app_trend_noisy": 3,
	"app_grid_frequency_clean": 3, "app_grid_frequency_noisy": 3,
	"app_grid_voltage_rms": 1, "app_grid_current_rms": 2,
	"app_grid_voltage_waveform": 1, "app_grid_current_waveform": 3,
}

func TestLayeredBlockFileProbe(t *testing.T) {
	if os.Getenv("QV_LAYERED_PROBE") != "1" {
		t.Skip("set QV_LAYERED_PROBE=1 to run the layered BlockFile probe")
	}
	seed := uint64(42)
	if value := os.Getenv("QV_LAYERED_PROBE_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	rowSizes := []int{127, 4097, 16384}
	if value := os.Getenv("QV_LAYERED_PROBE_ROWS"); value != "" {
		rowSizes = nil
		for _, field := range strings.Split(value, ",") {
			rows, err := strconv.Atoi(strings.TrimSpace(field))
			if err != nil || rows < 1 || rows > maxRows {
				t.Fatalf("invalid QV_LAYERED_PROBE_ROWS value %q", field)
			}
			rowSizes = append(rowSizes, rows)
		}
	}
	const blocks = 3
	t.Logf("seed=%d rows=%v blocks=%d tile=%d GOMAXPROCS=%d costs=%s", seed, rowSizes,
		blocks, layeredTileRows, runtime.GOMAXPROCS(0), cooperativeTimingUnit)
	for _, rows := range rowSizes {
		work := applicationWorkloads(rows, blocks, seed, func(string) bool { return true })
		work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
		work = append(work, frontTailRegimeWorkload(rows, blocks, seed))
		for _, w := range work {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				stamps, _, err := floatProbeTimes(w)
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				for _, codec := range layeredProbeCodecs(t, w, rows) {
					if w.blocks[0].valid != nil {
						codec = layeredWithNulls(codec, w.blocks[0].kind)
					}
					t.Run(codec.name, func(t *testing.T) {
						measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
					})
				}
			})
		}
	}
}

func layeredProbeCodecs(t *testing.T, w workload, rows int) []floatProbeCodec {
	t.Helper()
	kind := w.blocks[0].kind
	if kind != floatColumn {
		current := layeredCurrent(kind, rows, -1)
		codecs := []floatProbeCodec{current}
		switch w.name {
		case "app_hvac_mode_id", "app_hvac_mode_label", "app_hvac_mode_bounce", "app_alarm_bursts", "app_event_counts":
			codecs = append(codecs, newLayeredStates("state-byte-ids", kind, false, current),
				newLayeredStates("state-runs", kind, true, current))
		case "app_stock_price_ticks", "app_grid_energy_counter":
			prototype, err := newTwoStage(layeredTileRows, false, plain, zstd.SpeedDefault)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(prototype.close)
			codecs = append(codecs, floatProbeCodec{name: "integer-prototype-stage1",
				encode: func(f fixture) ([]byte, error) { return prototype.encode(f.column) },
				decode: func(b []byte, _ int) (column, error) { return prototype.decode(b) }})
		}
		return codecs
	}
	precision, known := layeredFixturePrecision[w.name]
	decimals := precision
	period := 0
	switch w.name {
	case "app_grid_voltage_waveform", "app_grid_current_waveform":
		period = 64
	}
	current := layeredCurrent(kind, rows, -1)
	codecs := []floatProbeCodec{current}
	if known {
		baselines := floatProbeCodecs(t, rows, precision)
		current = baselines[0]
		codecs = baselines // current, whole/tiled integer encoding, previous prototype
	} else if w.name != "app_grid_active_power" {
		decimals = 3
	}
	raw := &stageOneAblation{precision: decimals}
	rawRows := floatProbeCodec{name: "raw-rows", encode: raw.encode, decode: raw.decode}
	rawPlane := &stageOneAblation{precision: decimals, mode: stageOneAblationMode{planes: true}}
	front := newFloatFrontTailCodec("xdmi-front-tail", decimals, layeredTileRows, frontTailXDMI, true)
	options := layeredTickOptions{decimals: decimals, tileRows: layeredTileRows, mode: layeredAuto, correct: true}
	tickRows := newLayeredTickCodec("tick-correction-rows", options)
	options.planes = true
	tickPlanes := newLayeredTickCodec("tick-correction-planes", options)
	options.period = period
	routedTicks := newLayeredTickCodec("router-ticks", options)
	codecs = append(codecs, front, tickRows, tickPlanes, rawRows,
		floatProbeCodec{name: "raw-planes", encode: rawPlane.encode, decode: rawPlane.decode},
		newLayeredRouter(layeredTileRows, decimals, [4]floatProbeCodec{current, routedTicks, front, rawRows}))
	if w.name == "mixed_precision" || w.name == "changing_regimes" || w.name == "app_grid_active_power" {
		exact := options
		exact.correct = false
		codecs = append(codecs, newLayeredTickCodec("tick-exact-planes", exact))
	}
	if period != 0 {
		options.mode, options.correct = layeredLag, false
		codecs = append(codecs, newLayeredTickCodec("period-ticks-512", options))
		options.tileRows = 4096
		codecs = append(codecs, newLayeredTickCodec("period-ticks-4096", options))
	}
	switch w.name {
	case "app_sine_periodic", "app_sine_clean", "app_sine_noisy":
		// Exact period on the periodic control, nearby lag on the other two.
		options.period, options.mode = 173, layeredLagXOR
		options.tileRows = 4096 // price the seed over multiple periods
		codecs = append(codecs, newLayeredTickCodec("period-xor-planes", options))
	}
	if w.name == "sparse_spikes" || w.name == "app_sine_clean" || w.name == "app_sine_noisy" {
		p := &stageOneAblation{precision: decimals, mode: stageOneAblationMode{delta: true, planes: true, patch: true}}
		codecs = append(codecs, floatProbeCodec{name: "ordered-d2-pfor-planes", encode: p.encode, decode: p.decode})
	}
	return codecs
}

func TestLayeredTickRoundTrip(t *testing.T) {
	words := make([]uint64, 1051)
	for i := range words {
		words[i] = decimalReading(0.125+float64(i%64)*0.003, 1000)
	}
	words[90] = math.Float64bits(1e10 + 0.0003) // wide residual and exact correction
	words[130] = math.Float64bits(math.Copysign(0, -1))
	words[321] = math.Float64bits(0.1250003)
	f := prepare(column{kind: floatColumn, words: words})
	for _, mode := range []byte{layeredFOR, layeredD1, layeredD2, layeredLag, layeredLagXOR, layeredAuto} {
		for _, planes := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode=%d/planes=%t", mode, planes), func(t *testing.T) {
				codec := newLayeredTickCodec("test", layeredTickOptions{
					decimals: 3, tileRows: 512, period: 64, mode: mode, planes: planes, correct: true,
				})
				b := assertLayeredRoundTrip(t, codec, f)
				if mode != layeredAuto && b[1] != mode {
					t.Fatalf("wanted actual mode %d, got %d", mode, b[1])
				}
				if mode == layeredD1 && (binary.LittleEndian.Uint16(b[3:5]) == 0 ||
					binary.LittleEndian.Uint16(b[5:7]) == 0) {
					t.Fatal("test did not exercise both kinds of patch")
				}
				for _, invalid := range [][]byte{b[:len(b)-1], append(bytes.Clone(b), 0)} {
					if _, err := codec.decode(invalid, f.rows()); err == nil {
						t.Fatal("accepted malformed payload")
					}
				}
			})
		}
	}
	extreme := prepare(column{kind: floatColumn, words: []uint64{
		math.Float64bits(math.MaxFloat64), math.Float64bits(math.SmallestNonzeroFloat64),
		math.Float64bits(math.Inf(1)), 0x7ff8000000000042,
	}})
	codec := newLayeredTickCodec("test", layeredTickOptions{decimals: 3, tileRows: 512, mode: layeredAuto, correct: true})
	if b := assertLayeredRoundTrip(t, codec, extreme); b[1] != layeredRaw {
		t.Fatal("out-of-range tick did not use raw fallback")
	}
}

func TestLayeredNullablePeriodAndStates(t *testing.T) {
	c := (column{kind: floatColumn}).resize(413)
	c.valid = make([]byte, (c.rows()+7)/8)
	for i := 0; i < c.rows(); i++ {
		c.words[i] = decimalReading(float64(i%64)*0.02, 1000)
		if i > 0 && (i < 196 || i > 204) {
			c.valid[i/8] |= 1 << (i % 8)
		}
	}
	period := newLayeredTickCodec("period", layeredTickOptions{decimals: 3, tileRows: 512, period: 64, mode: layeredLag})
	nullable := layeredWithNulls(period, floatColumn)
	b := assertLayeredRoundTrip(t, nullable, prepare(c))
	r := byteReader{b: b[len(c.valid):]}
	for _, row := range []int{1, 205} {
		n := r.uvarint()
		run := r.take(int(n))
		if len(run) < 17 || run[1] != layeredLag || binary.LittleEndian.Uint64(run[9:17]) != uint64((row%64)*20) {
			t.Fatalf("run after gap did not store new phase seed at row %d", row)
		}
	}
	clear(c.valid)
	if b := assertLayeredRoundTrip(t, nullable, prepare(c)); len(b) != len(c.valid) {
		t.Fatal("all-null block wrote value payload")
	}
	for _, runs := range []bool{false, true} {
		c := prepare(column{kind: stringColumn, text: []string{"", "制冷", "制冷", "制热", ""}})
		codec := newLayeredStates("test", c.kind, runs, layeredCurrent(c.kind, c.rows(), -1))
		b := assertLayeredRoundTrip(t, codec, c)
		if _, err := codec.decode(b[:len(b)-1], c.rows()); err == nil {
			t.Fatal("accepted truncated state stream")
		}
	}
	c = (column{kind: integerColumn}).resize(257)
	for i := range c.words {
		c.words[i] = uint64(100*i + 1)
	}
	codec := newLayeredStates("test", c.kind, false, layeredCurrent(c.kind, c.rows(), -1))
	if b := assertLayeredRoundTrip(t, codec, prepare(c)); b[0] != 0 {
		t.Fatal("oversized dictionary did not fall back")
	}
}

func TestLayeredRouterRoundTrip(t *testing.T) {
	w := frontTailRegimeWorkload(4097, 1, 42)
	f := w.blocks[0]
	for _, codec := range layeredProbeCodecs(t, w, f.rows()) {
		if codec.name != "layered-auto" {
			continue
		}
		b := assertLayeredRoundTrip(t, codec, f)
		r := byteReader{b: b}
		var seen [4]bool
		for len(r.b) != 0 && r.err == nil {
			mode, size := r.octet(), r.uvarint()
			if int(mode) >= len(seen) || size == 0 || size > uint64(len(r.b)) {
				t.Fatal("invalid router directory")
			}
			seen[mode] = true
			r.take(int(size))
		}
		if !seen[0] || !seen[1] || !(seen[2] || seen[3]) {
			t.Fatalf("changing regimes used route flags %v", seen)
		}
		bad := bytes.Clone(b)
		bad[0] = 255
		if _, err := codec.decode(bad, f.rows()); err == nil {
			t.Fatal("accepted unknown route")
		}
		return
	}
	t.Fatal("missing adaptive route")
}

func assertLayeredRoundTrip(t *testing.T, codec floatProbeCodec, f fixture) []byte {
	t.Helper()
	b, err := codec.encode(f)
	if err != nil {
		t.Fatal(err)
	}
	got, err := codec.decode(b, f.rows())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := compare(f.column, got, false); err != nil {
		t.Fatal(err)
	}
	return b
}
