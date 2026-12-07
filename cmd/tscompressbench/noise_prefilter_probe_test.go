package main

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/mababaNiubi/variant"
)

const noiseTileRows = 512

type noisePrefilterStats struct {
	gridRows, impulseRows int
}

// The model is used only as a predictor. The codec stores the difference from
// the target bit pattern, including any measurement below the device's grid.
func normalizeNoiseTile(dst, src []uint64, decimals uint8, grid bool) noisePrefilterStats {
	var stats noisePrefilterStats
	copy(dst, src)
	if len(src) < 16 {
		return stats
	}
	scale := decimalScales[decimals]
	var steps [32]float64
	sampled, exact, wide := 0, 0, 0
	// Inspect short runs from three parts of the tile. Distant pairs would
	// overestimate ordinary local steps and hide brief impulses.
	width := min(10, (len(src)-1)/3)
	for window := range 3 {
		start := 1 + window*(len(src)-1-width)/2
		for i := start; i < start+width; i++ {
			if src[i]^src[i-1] >= 1<<53 {
				wide++
			}
			if grid {
				if _, ok := scaledWord(src[i], scale); ok {
					exact++
				}
			}
			step := math.Abs(math.Float64frombits(src[i]) - math.Float64frombits(src[i-1]))
			if math.IsNaN(step) {
				step = math.Inf(1)
			}
			steps[sampled] = step
			sampled++
		}
	}
	if exact == 0 && wide*2 >= sampled {
		return stats
	}
	grid = grid && exact*8 >= sampled*7
	if grid {
		offGrid := 0
		for i, word := range src {
			q, correction, ok := nearestLayeredTick(word, scale)
			if ok && correction == 0 {
				continue
			}
			offGrid++
			if offGrid*8 > len(src) {
				copy(dst, src)
				stats.gridRows = 0
				grid = false
				break
			}
			if ok {
				dst[i] = math.Float64bits(float64(int64(q)) / scale)
				stats.gridRows++
			}
		}
	}
	slices.Sort(steps[:sampled])
	typical := steps[sampled*3/4]
	for i := 1; i+1 < len(src); i++ {
		left, center, right := math.Float64frombits(dst[i-1]), math.Float64frombits(dst[i]), math.Float64frombits(dst[i+1])
		if replacement, ok := noiseImpulse(left, center, right, typical, scale, grid); ok {
			dst[i] = math.Float64bits(replacement)
			stats.impulseRows++
			// Protected adjacent points serve as the evidence for each impulse.
			i++
		}
	}
	if stats.impulseRows*16 > len(src) {
		// Too many exceptions indicate a regime or dense noise. Restore the tile,
		// leaving it eligible for the existing raw/byte-plane modes.
		copy(dst, src)
		return noisePrefilterStats{}
	}
	return stats
}

func noiseImpulse(left, center, right, typical, scale float64, grid bool) (float64, bool) {
	span := math.Abs(right - left)
	if span > 2*typical || math.IsInf(typical, 0) {
		return 0, false
	}
	a, b := center-left, center-right
	distance := min(math.Abs(a), math.Abs(b))
	if (a < 0) != (b < 0) || !(distance > 8*max(span, typical)) || math.IsInf(distance, 0) {
		return 0, false
	}
	replacement := left/2 + right/2
	if grid {
		q, _, ok := nearestLayeredTick(math.Float64bits(replacement), scale)
		if !ok {
			return 0, false
		}
		replacement = float64(int64(q)) / scale
	}
	return replacement, true
}

func normalizeNoiseBlock(dst, src []uint64, decimals uint8, grid bool) noisePrefilterStats {
	var stats noisePrefilterStats
	for start := 0; start < len(src); start += noiseTileRows {
		end := min(start+noiseTileRows, len(src))
		n := normalizeNoiseTile(dst[start:end], src[start:end], decimals, grid)
		stats.gridRows += n.gridRows
		stats.impulseRows += n.impulseRows
	}
	return stats
}

// Layout: [main length][patch count][main stream][delta row, XOR correction]…
// The inner codec sees only the normalized values. No correction feeds its predictor.
func newNoisePrefilterCodec(name string, main floatProbeCodec, decimals uint8, grid bool) floatProbeCodec {
	var out, patches []byte
	var words []uint64
	var boxed []variant.Variant
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		c := f.column
		words = grow(words, len(c.words))
		normalizeNoiseBlock(words, c.words, decimals, grid)
		patches = patches[:0]
		last, count := -1, 0
		for i, word := range words {
			correction := c.words[i] ^ word
			if correction != 0 {
				if count == 0 {
					boxed = grow(boxed, len(words))
					copy(boxed, f.boxed)
				}
				boxed[i] = variant.NewFloat64(math.Float64frombits(word))
				patches = binary.AppendUvarint(patches, uint64(i-last))
				patches = binary.AppendUvarint(patches, correction)
				last, count = i, count+1
			}
		}
		if count != 0 {
			f.words, f.boxed = words, boxed
		}
		payload, err := main.encode(f)
		if err != nil {
			return nil, err
		}
		out = binary.AppendUvarint(out[:0], uint64(len(payload)))
		out = binary.AppendUvarint(out, uint64(count))
		out = append(out, payload...)
		return append(out, patches...), nil
	}, decode: func(b []byte, rows int) (column, error) {
		r := byteReader{b: b}
		n, count := r.uvarint(), r.uvarint()
		if r.err != nil || rows < 1 || rows > maxRows || n == 0 || n > uint64(len(r.b)) || count > uint64(rows) {
			return column{}, errBlock
		}
		result, err := main.decode(r.take(int(n)), rows)
		if err != nil {
			return column{}, err
		}
		last := -1
		for range count {
			gap, bits := r.uvarint(), r.uvarint()
			if gap == 0 || gap > uint64(rows-1-last) || bits == 0 {
				return column{}, errBlock
			}
			last += int(gap)
			result.words[last] ^= bits
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return result, nil
	}}
}

func TestNoisePrefilterBlockFileProbe(t *testing.T) {
	if os.Getenv("QV_NOISE_PREFILTER_PROBE") != "1" {
		t.Skip("set QV_NOISE_PREFILTER_PROBE=1 to run the BlockFile noise prefilter probe")
	}
	seed := uint64(42)
	if value := os.Getenv("QV_LAYERED_PROBE_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	const rows, blocks = 16384, 3
	t.Logf("rows=%d blocks=%d seed=%d costs=%s", rows, blocks, seed, cooperativeTimingUnit)
	work := applicationWorkloads(rows, blocks, seed, func(name string) bool {
		switch name {
		case "app_temperature_clean", "app_temperature_faults", "app_grid_frequency_noisy", "app_grid_current_waveform", "app_grid_active_power", "app_sine_noisy", "app_trend_noisy":
			return true
		}
		return false
	})
	work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
	work = append(work, frontTailRegimeWorkload(rows, blocks, seed))
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			decimals, known := layeredFixturePrecision[w.name]
			if !known && w.name != "app_grid_active_power" {
				decimals = 3
			}
			previous := layeredProbeCodecs(t, w, rows)
			codecs := []floatProbeCodec{previous[0]}
			var router floatProbeCodec
			for _, candidate := range previous {
				if candidate.name == "layered-auto" {
					router = candidate
					break
				}
			}
			d2 := &stageOneAblation{precision: decimals, mode: stageOneAblationMode{delta: true, planes: true, patch: true}}
			d2Codec := floatProbeCodec{name: "ordered-d2-pfor-planes", encode: d2.encode, decode: d2.decode}
			codecs = append(codecs, router,
				newNoisePrefilterCodec("grid-impulse-before-router", router, decimals, true),
				d2Codec, newNoisePrefilterCodec("impulse-before-d2-pfor", d2Codec, decimals, false))
			for i, f := range w.blocks {
				src := zstdProfileWords(f)
				view := make([]uint64, len(src))
				stats := normalizeNoiseBlock(view, src, decimals, true)
				before, after := profileZstdSeries(src, decimals), profileZstdSeries(view, decimals)
				t.Logf("NOISE_PROFILE %s %d rows=%d grid=%d impulse=%d exact=%d/%d narrowD2=%d/%d lag=%d/%d",
					w.name, i, len(src), stats.gridRows, stats.impulseRows, before.exact, after.exact,
					before.narrowD2, after.narrowD2, before.period, after.period)
			}
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			for _, codec := range codecs {
				if w.blocks[0].valid != nil {
					codec = layeredWithNulls(codec, w.blocks[0].kind)
				}
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
			}
		})
	}
}

func TestNoisePrefilterExactRoundTrip(t *testing.T) {
	const rows = 529
	words := make([]uint64, rows)
	for i := range words {
		words[i] = decimalReading(50+float64(i)*0.001, 1000)
	}
	words[7] = math.Float64bits(50.0070009) // sub-tick deviation
	words[130] = math.Float64bits(600)
	for i := 201; i < rows; i++ {
		words[i] = decimalReading(64+float64(i)*0.001, 1000) // sustained level step
	}
	words[0] = math.Float64bits(math.Copysign(0, -1))
	words[rows-1] = 0x7ff8000000000042 // special bits remain reversible
	normalized := make([]uint64, rows)
	stats := normalizeNoiseBlock(normalized, words, 3, true)
	if stats.gridRows == 0 || stats.impulseRows != 1 || normalized[7] == words[7] || normalized[130] == words[130] || normalized[201] != words[201] {
		t.Fatalf("unexpected split: %+v", stats)
	}
	raw := &stageOneAblation{precision: 3, mode: stageOneAblationMode{planes: true}}
	codec := newNoisePrefilterCodec("test", floatProbeCodec{encode: raw.encode, decode: raw.decode}, 3, true)
	b := assertLayeredRoundTrip(t, codec, prepare(column{kind: floatColumn, words: words}))
	for i, invalid := range [][]byte{b[:len(b)-1], append(bytes.Clone(b), 0, 1)} {
		if _, err := codec.decode(invalid, rows); err == nil {
			t.Fatalf("accepted malformed patch case %d", i)
		}
	}
}
