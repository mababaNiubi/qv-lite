package main

import (
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

type zstdSeriesProfile struct {
	exact, repeats, wideXOR, narrowD2, samples int
	period                                     int
	periodTicks                                bool
	varied                                     bool
}

func (p zstdSeriesProfile) longPlateau() bool {
	return p.samples > 0 && p.repeats*32 >= p.samples*31
}

func zstdProfileWords(f fixture) []uint64 {
	if f.valid == nil {
		return f.words
	}
	// A missing row breaks the sampling cadence. Profile a contiguous valid run.
	var longest []uint64
	start := 0
	for end := range f.words {
		if f.isValid(end) {
			continue
		}
		if end-start > len(longest) {
			longest = f.words[start:end]
		}
		start = end + 1
	}
	if len(f.words)-start > len(longest) {
		longest = f.words[start:]
	}
	return longest
}

// Sample three contiguous windows so widths and repetition keep their local meaning.
func profileZstdSeries(words []uint64, decimals uint8) zstdSeriesProfile {
	var p zstdSeriesProfile
	size := min(32, len(words))
	windows := 1
	if len(words) >= 3*size && size > 0 {
		windows = 3
	}
	scale := decimalScales[decimals]
	minHits, maxHits := size, 0
	for window := range windows {
		start := window * (len(words) - size) / max(1, windows-1)
		hits := 0
		for i := start; i < start+size; i++ {
			if _, ok := scaledWord(words[i], scale); ok {
				hits++
			}
			if i > 0 {
				x := words[i] ^ words[i-1]
				if x == 0 {
					p.repeats++
				}
				if bits.Len64(x) >= 54 {
					p.wideXOR++
				}
			}
			if i >= 2 && residual(floatColumn, deltaTwo, words, i, 0, 0) <= 255 {
				p.narrowD2++
			}
		}
		minHits, maxHits = min(minHits, hits), max(maxHits, hits)
		p.exact += hits
		p.samples += size
	}
	p.varied = (maxHits-minHits)*2 >= size && size > 0
	if p.repeats*8 < p.samples*7 {
		p.period, p.periodTicks = profileZstdPeriod(words, decimals, p.exact*20 >= p.samples*19)
	}
	return p
}

// Price integer differences when all values inspected by the search round-trip.
// A candidate must narrow residuals in two separate windows. The seed cost
// favors the fundamental period when several multiples predict equally well.
func profileZstdPeriod(words []uint64, decimals uint8, useTicks bool) (int, bool) {
	const window = 32
	limit := min(256, (len(words)-2*window)/3)
	if limit < 8 {
		return 0, false
	}
	positions := [2]int{limit, len(words) - window}
	values := words
	if useTicks {
		ticks := make([]uint64, 2*(limit+window))
		values = ticks
		for x, start := range positions {
			end := (x + 1) * (limit + window)
			part := words[start-limit : start+window]
			for i, word := range part {
				q, ok := scaledWord(word, decimalScales[decimals])
				if !ok {
					return profileZstdPeriod(words, decimals, false)
				}
				ticks[end-len(part)+i] = q
			}
			positions[x] = end - window
		}
	}
	cost := func(start, lag int) int {
		n := 0
		for i := start; i < start+window; i++ {
			x := values[i] ^ values[i-lag]
			if useTicks {
				x = tsdb.ZigZagEncode(int64(values[i] - values[i-lag]))
			}
			n += (bits.Len64(x) + 7) / 8
		}
		return n
	}
	first, last := cost(positions[0], 1), cost(positions[1], 1)
	if min(first, last) < window/4 {
		return 0, false
	}
	best, score := 0, 0
	horizon := min(4096, len(words))
	for lag := 8; lag <= limit; lag++ {
		a, b := cost(positions[0], lag), cost(positions[1], lag)
		if 4*a > 3*first || 4*b > 3*last {
			continue
		}
		saving := (first+last-a-b)*(horizon-lag)/(2*window) - lag*8
		if saving > score {
			best, score = lag, saving
		}
	}
	return best, useTicks && best != 0
}

func buildProfiledZstdCandidates(t *testing.T, w workload, p zstdSeriesProfile, decimals uint8) []floatProbeCodec {
	t.Helper()
	rows := w.blocks[0].rows()
	previous := layeredProbeCodecs(t, w, rows)
	if w.blocks[0].kind != floatColumn {
		f := w.blocks[0]
		current := previous[0]
		candidates := []floatProbeCodec{current}
		distinct, repeats, samples := profileZstdStates(f)
		t.Logf("STATE_PROFILE %s distinct=%d repeats=%d samples=%d", w.name, distinct, repeats, samples)
		if distinct <= 64 {
			candidates = append(candidates, newLayeredStates("state-byte-ids", f.kind, false, current))
			if 2*repeats >= samples {
				candidates = append(candidates, newLayeredStates("state-runs", f.kind, true, current))
			}
		}
		for _, codec := range previous {
			if codec.name == "integer-prototype-stage1" {
				candidates = append(candidates, codec)
			}
		}
		return candidates
	}
	var candidates []floatProbeCodec
	for _, codec := range previous {
		if (p.samples == 0 || p.longPlateau()) && codec.name != "current" && codec.name != "layered-auto" {
			continue
		}
		switch codec.name {
		case "current", "layered-auto":
			candidates = append(candidates, codec)
		case "decimal-simple8b", "decimal-tiles-512":
			if p.exact*7 >= p.samples*6 {
				candidates = append(candidates, codec)
			}
		case "tick-correction-rows", "tick-correction-planes":
			if p.exact*7 >= p.samples*6 && p.repeats*8 < p.samples*7 {
				candidates = append(candidates, codec)
			}
		case "xdmi-front-tail":
			if p.varied || p.wideXOR*2 < p.samples {
				candidates = append(candidates, codec)
			}
		case "raw-rows", "raw-planes":
			if p.wideXOR*3 >= p.samples || p.exact*2 < p.samples {
				candidates = append(candidates, codec)
			}
		}
	}
	if p.samples == 0 || p.longPlateau() {
		return candidates
	}
	if p.exact*7 >= p.samples*6 && p.repeats*8 < p.samples*7 {
		options := layeredTickOptions{decimals: decimals, tileRows: 512, mode: layeredAuto, correct: true, planes: true, splitHigh: true}
		candidates = append(candidates, newLayeredTickCodec("tick-high-suffix", options))
	}
	if p.narrowD2*2 >= p.samples || (p.exact*2 < p.samples && p.wideXOR*2 < p.samples) {
		codec := &stageOneAblation{precision: decimals, mode: stageOneAblationMode{delta: true, planes: true, patch: true}}
		candidates = append(candidates, floatProbeCodec{name: "ordered-d2-pfor-planes", encode: codec.encode, decode: codec.decode})
	}
	if p.period != 0 {
		mode := byte(layeredLagXOR)
		if p.periodTicks {
			mode = layeredLag
		}
		options := layeredTickOptions{decimals: decimals, tileRows: 4096, period: p.period, mode: mode, correct: true, planes: true}
		candidates = append(candidates, newLayeredTickCodec("detected-period", options))
		if p.periodTicks {
			options.splitHigh = true
			candidates = append(candidates, newLayeredTickCodec("detected-period-high-suffix", options))
		}
	}
	return candidates
}

func profileZstdStates(f fixture) (distinct, repeats, samples int) {
	seen := make(map[layeredState]struct{}, 64)
	value := func(i int) layeredState {
		if f.kind == stringColumn {
			return layeredState{text: f.text[i]}
		}
		return layeredState{word: f.words[i]}
	}
	size := min(128, f.rows())
	windows := 1
	if f.rows() >= 3*size {
		windows = 3
	}
	for window := range windows {
		start := window * (f.rows() - size) / max(1, windows-1)
		for i := start; i < start+size; i++ {
			if f.isValid(i) {
				v := value(i)
				seen[v] = struct{}{}
				samples++
				if i > start && f.isValid(i-1) && v == value(i-1) {
					repeats++
				}
			}
		}
	}
	return len(seen), repeats, samples
}

func measureProfiledZstd(t *testing.T, codecs []floatProbeCodec, w workload) []zstdProbeResult {
	t.Helper()
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	results := make([]zstdProbeResult, len(codecs))
	for i, codec := range codecs {
		if w.blocks[0].valid != nil {
			codec = layeredWithNulls(codec, w.blocks[0].kind)
		}
		results[i] = measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
	}
	return results
}

func bestProfiledRoute(results []zstdProbeResult, cpuBudget float64) int {
	best := 0 // current
	for i, result := range results {
		if result.totalCost <= cpuBudget && (result.diskBytes < results[best].diskBytes ||
			(result.diskBytes == results[best].diskBytes && result.totalCost < results[best].totalCost)) {
			best = i
		}
	}
	return best
}

func TestProfiledZstdSelection(t *testing.T) {
	if os.Getenv("QV_PROFILED_ZSTD_PROBE") != "1" {
		t.Skip("set QV_PROFILED_ZSTD_PROBE=1 to run result-based Zstd route selection")
	}
	seed := uint64(42)
	if value := os.Getenv("QV_LAYERED_PROBE_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	const rows, blocks, budgetFactor = 16384, 3, 1.10
	work := applicationWorkloads(rows, blocks, seed, func(string) bool { return true })
	work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
	work = append(work, frontTailRegimeWorkload(rows, blocks, seed))
	t.Logf("seed=%d rows=%d calibration=1 held-out=2 budget_factor=%.2f costs=%s", seed, rows, budgetFactor, cooperativeTimingUnit)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			var p zstdSeriesProfile
			decimals, known := layeredFixturePrecision[w.name]
			if !known && w.name != "app_grid_active_power" {
				decimals = 3
			}
			if w.blocks[0].kind == floatColumn {
				p = profileZstdSeries(zstdProfileWords(w.blocks[0]), decimals)
				t.Logf("PROFILE %s %+v", w.name, p)
			}
			codecs := buildProfiledZstdCandidates(t, w, p, decimals)
			cal := w
			cal.blocks = w.blocks[:1]
			t.Log("calibration block")
			calibration := measureProfiledZstd(t, codecs, cal)
			selected := bestProfiledRoute(calibration, budgetFactor*calibration[0].totalCost)
			if p.longPlateau() {
				selected = 0
			}
			t.Log("held-out blocks")
			hold := w
			hold.blocks = w.blocks[1:]
			actual := measureProfiledZstd(t, codecs, hold)
			budget := budgetFactor * actual[0].totalCost
			oracle := bestProfiledRoute(actual, budget)
			legacy := 0
			for i, codec := range codecs {
				if codec.name == "layered-auto" {
					legacy = i
					break
				}
			}
			t.Logf("SELECTION %s %d %s %s %d %d %d %d %.2f %.2f %.2f %.2f",
				w.name, len(codecs), codecs[selected].name, codecs[oracle].name, actual[0].diskBytes,
				actual[legacy].diskBytes, actual[selected].diskBytes, actual[oracle].diskBytes,
				actual[0].totalCost, actual[legacy].totalCost, actual[selected].totalCost, budget)
		})
	}
}

func TestZstdSeriesFeatureDetection(t *testing.T) {
	for _, test := range []struct {
		name    string
		period  int
		ticks   bool
		decimal uint8
	}{
		{"app_sine_periodic", 173, false, 3},
		{"app_grid_voltage_waveform", 64, true, 1},
		{"app_grid_current_waveform", 64, true, 3},
		{"app_grid_frequency_noisy", 0, false, 3},
		{"app_sine_noisy", 0, false, 3},
	} {
		w := applicationWorkloads(16384, 1, 42, func(name string) bool { return name == test.name })[0]
		p := profileZstdSeries(w.blocks[0].words, test.decimal)
		if p.period != test.period || p.periodTicks != test.ticks {
			t.Errorf("%s got lag %d ticks=%t, want lag %d ticks=%t", test.name, p.period, p.periodTicks, test.period, test.ticks)
		}
	}
}

func TestZstdHighSuffixRoundTrip(t *testing.T) {
	words := make([]uint64, 513)
	for i := range words {
		words[i] = decimalReading(float64(i)*0.03, 1000)
	}
	words[90] = decimalReading(90000.003, 1000)
	words[130] = decimalReading(-50000.018, 1000)
	for _, planes := range []bool{false, true} {
		t.Run(fmt.Sprintf("planes=%t", planes), func(t *testing.T) {
			codec := newLayeredTickCodec("test", layeredTickOptions{decimals: 3, tileRows: 512, mode: layeredD1, planes: planes, splitHigh: true})
			data := assertLayeredRoundTrip(t, codec, prepare(column{kind: floatColumn, words: words}))
			if data[1] != layeredD1 || data[2] != 1 || data[3] == 0 {
				t.Fatal("fixture did not exercise fixed low bytes with a high suffix")
			}
		})
	}
}

func TestZstdCalibrationBudget(t *testing.T) {
	results := []zstdProbeResult{
		{diskBytes: 1000, totalCost: 100},
		{diskBytes: 600, totalCost: 111},
		{diskBytes: 700, totalCost: 109},
		{diskBytes: 700, totalCost: 101},
	}
	if got := bestProfiledRoute(results, 110); got != 3 {
		t.Fatalf("selected index %d, want the smaller eligible route with the lower CPU cost", got)
	}
	if got := bestProfiledRoute(results, 100); got != 0 {
		t.Fatalf("selected index %d, want baseline when neither smaller route fits", got)
	}
}
