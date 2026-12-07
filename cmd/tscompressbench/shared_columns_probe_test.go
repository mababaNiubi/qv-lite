package main

import (
	"encoding/binary"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

const (
	pairedProbeTimeTag   = byte(0xf1)
	pairedProbeOffsetTag = byte(0xf2)
)

type pairedProbe struct {
	data          workload
	first, second []probeTimeRange
	aligned       []bool
}

// Reuse the source models and their precision; compare the relationship and
// time-axis representation while every route sees identical input.
func pairedProbeWorkloads(t *testing.T, rows int, seed uint64) []pairedProbe {
	t.Helper()
	selected := func(name string) bool {
		return name == "app_grid_frequency_clean" || name == "app_grid_frequency_noisy" ||
			name == "app_stock_price_float" || name == "app_stock_quote_bounce"
	}
	sources := applicationWorkloads(rows, 3, seed, selected)
	reference := make(map[string]workload, len(sources))
	for _, w := range sources {
		reference[w.name] = w
	}
	unrelated := applicationWorkloads(rows, 3, seed+1, func(name string) bool { return name == "app_stock_quote_bounce" })[0]
	clockSources := counterExceptionWorkloads(rows)
	clock := clockSources[0]
	ticks := func(word uint64, scale float64) uint64 {
		n := int64(math.Round(math.Float64frombits(word) * scale))
		if math.Float64bits(float64(n)/scale) != word {
			t.Fatalf("expected exact integer grid for %016x", word)
		}
		return uint64(n)
	}
	var out []pairedProbe
	for _, trial := range []struct {
		name        string
		left, right workload
		scale       float64
		clockMode   string
	}{
		{"frequency-pair", reference["app_grid_frequency_clean"], reference["app_grid_frequency_noisy"], 1000, ""},
		{"quotes-pair", reference["app_stock_price_float"], reference["app_stock_quote_bounce"], 100, ""},
		{"quotes-independent", reference["app_stock_price_float"], unrelated, 100, ""},
		{"quotes-misaligned", reference["app_stock_price_float"], reference["app_stock_quote_bounce"], 100, "jitter"},
		{"quotes-clock-drift", reference["app_stock_price_float"], reference["app_stock_quote_bounce"], 100, "drift"},
		{"quotes-other-clock", reference["app_stock_price_float"], unrelated, 100, "separate"},
	} {
		left, right := trial.left, trial.right
		left.blocks, right.blocks = slices.Clone(left.blocks), slices.Clone(right.blocks)
		p := pairedProbe{data: workload{name: trial.name}}
		for i := range left.blocks {
			a, b := &left.blocks[i], &right.blocks[i]
			a.times, b.times = clock.blocks[i].times, clock.blocks[i].times
			switch trial.clockMode {
			case "jitter", "drift":
				b.times = slices.Clone(b.times)
				for row := range b.times {
					if trial.clockMode == "jitter" {
						b.times[row] += int64(row%13 + 1)
					} else {
						b.times[row] += int64(123 + (i*rows+row)/32)
					}
				}
			case "separate":
				b.times = clockSources[1].blocks[i].times
			}
			c := (column{kind: integerColumn}).resize(2 * rows)
			for row := range rows {
				c.words[row] = ticks(a.words[row], trial.scale)
				c.words[rows+row] = ticks(b.words[row], trial.scale)
			}
			f := prepare(c)
			f.times = append(slices.Clone(a.times), b.times...)
			p.data.blocks = append(p.data.blocks, f)
			p.aligned = append(p.aligned, slices.Equal(a.times, b.times))
		}
		var err error
		if p.first, _, err = floatProbeTimes(left); err != nil {
			t.Fatal(err)
		}
		if p.second, _, err = floatProbeTimes(right); err != nil {
			t.Fatal(err)
		}
		out = append(out, p)
	}
	return out
}

type pairTimePolicy uint8

const (
	separateTimes pairTimePolicy = iota
	equalTimes
	offsetTimes
)

func (p pairedProbe) timeRanges(policy pairTimePolicy) ([]probeTimeRange, int) {
	ranges := make([]probeTimeRange, len(p.first))
	rows := p.data.blocks[0].rows() / 2
	offsets := make([]uint64, rows)
	shared := 0
	for i, a := range p.first {
		b := p.second[i]
		payload := binary.AppendUvarint([]byte{pairedProbeTimeTag}, uint64(len(a.payload)))
		payload = append(payload, a.payload...)
		var patch []byte
		if policy == offsetTimes && !p.aligned[i] {
			times := p.data.blocks[i].times
			for row := range offsets {
				offsets[row] = uint64(times[rows+row]) - uint64(times[row])
			}
			patch = appendCompactPairOffsets(offsets, len(b.payload))
		}
		switch {
		case policy != separateTimes && p.aligned[i]:
			shared++
		case len(patch) != 0:
			payload[0] = pairedProbeOffsetTag
			payload = append(payload, patch...)
			shared++
		default:
			payload = append(payload, b.payload...)
		}
		ranges[i] = probeTimeRange{first: min(a.first, b.first), last: max(a.last, b.last), payload: payload}
	}
	return ranges, shared
}

func readPairedProbeTimes(payload []byte, dst []int64, offsets bool) error {
	if len(dst) == 0 || len(dst)%2 != 0 {
		return errBlock
	}
	r := byteReader{b: payload}
	size := r.uvarint()
	if r.err != nil || size == 0 || size > uint64(len(r.b)) {
		return errBlock
	}
	a, b := dst[:len(dst)/2], dst[len(dst)/2:]
	if err := readCurrentProbeTimes(r.take(int(size)), a); err != nil {
		return err
	}
	if offsets {
		return readCompactPairOffsets(r.b, len(b), func(row int, offset uint64) {
			b[row] = int64(uint64(a[row]) + offset)
		})
	}
	if len(r.b) == 0 {
		copy(b, a)
		return nil
	}
	return readCurrentProbeTimes(r.b, b)
}

type pairValuePolicy uint8

const (
	separateValues pairValuePolicy = iota
	referenceValues
	sampledReferenceValues
	packedReferenceValues
)

// Look at multiple evenly spaced windows, including contiguous steps inside
// each. This is a cheap width proxy, separate from the actual Zstd decision.
func sampledPairGain(a, b []uint64) bool {
	const windows, steps = 8, 16
	n := len(a) - 1
	count := min(steps, n/windows)
	var direct, shared int
	for window := range windows {
		first := window*(n-count)/(windows-1) + 1
		for row := first; row < first+count; row++ {
			da, db := a[row]-a[row-1], b[row]-b[row-1]
			direct += bits.Len64(zigzagWord(db))
			shared += bits.Len64(zigzagWord(db - da))
		}
	}
	return shared < direct
}

func zigzagWord(word uint64) uint64 {
	return word<<1 ^ uint64(int64(word)>>63)
}

func pairedValuesCodec(rows int, policy pairValuePolicy, current bool, referenceBlocks *int) floatProbeCodec {
	opts := columncodec.Options{TileRows: 512}
	left := reviewColumnCodec("a", integerColumn, opts)
	right := reviewColumnCodec("b", integerColumn, opts)
	if current {
		left = layeredCurrent(integerColumn, rows, -1)
		right = layeredCurrent(integerColumn, rows, -1)
	}
	coded := (column{kind: integerColumn}).resize(rows)
	return floatProbeCodec{
		encode: func(f fixture) ([]byte, error) {
			a := layeredSlice(f, 0, rows)
			b := layeredSlice(f, rows, 2*rows)
			mode := byte(0)
			if (policy == referenceValues || policy == sampledReferenceValues) &&
				slices.Equal(f.times[:rows], f.times[rows:]) &&
				(policy == referenceValues || sampledPairGain(a.words, b.words)) {
				for i, word := range b.words {
					coded.words[i] = word - (a.words[i] - a.words[0])
				}
				b.column = coded
				mode = 1
				(*referenceBlocks)++
			}
			first, err := left.encode(a)
			if err != nil {
				return nil, err
			}
			second, err := right.encode(b)
			if err != nil {
				return nil, err
			}
			if policy == packedReferenceValues && slices.Equal(f.times[:rows], f.times[rows:]) {
				if packed := packPairReference(a.words, b.words, coded.words, len(second)); len(packed) != 0 {
					mode, second = 2, packed
					(*referenceBlocks)++
				}
			}
			dst := binary.AppendUvarint([]byte{mode}, uint64(len(first)))
			return append(append(dst, first...), second...), nil
		},
		decodeTimed: func(payload []byte, times []int64) (column, error) {
			if len(times) != 2*rows {
				return column{}, errBlock
			}
			r := byteReader{b: payload}
			mode, size := r.octet(), r.uvarint()
			if r.err != nil || mode > 2 || size == 0 || size >= uint64(len(r.b)) {
				return column{}, errBlock
			}
			a, err := left.decode(r.take(int(size)), rows)
			if err != nil {
				return column{}, err
			}
			if mode != 0 && !slices.Equal(times[:rows], times[rows:]) {
				return column{}, errBlock
			}
			if mode == 2 {
				a.words = append(a.words, make([]uint64, rows)...)
				err := readCompactPairOffsets(r.b, rows, func(row int, residual uint64) {
					a.words[rows+row] = residual + (a.words[row] - a.words[0])
				})
				return a, err
			}
			b, err := right.decode(r.b, rows)
			if err != nil {
				return column{}, err
			}
			if mode == 1 {
				for i := range b.words {
					b.words[i] += a.words[i] - a.words[0]
				}
			}
			a.words = append(a.words, b.words...)
			return a, nil
		},
	}
}

func packPairReference(a, b, scratch []uint64, budget int) []byte {
	span := compactPairSpan(len(b), budget)
	low, high := int64(b[0]), int64(b[0])
	anchor := a[0]
	for i, word := range b {
		difference := word - (a[i] - anchor)
		scratch[i] = difference
		low = min(low, int64(difference))
		high = max(high, int64(difference))
		if uint64(high)-uint64(low) > span {
			return nil
		}
	}
	return appendPairOffsetsWithinSpan(scratch, budget, low, high)
}

func TestSharedColumnsBlockFile(t *testing.T) {
	if os.Getenv("QV_SHARED_COLUMNS_PROBE") != "1" {
		t.Skip("set QV_SHARED_COLUMNS_PROBE=1 to compare two-column layouts")
	}
	for _, rows := range []int{1024, 8192} {
		for _, seed := range []uint64{42, 137} {
			for _, p := range pairedProbeWorkloads(t, rows, seed) {
				for _, route := range []struct {
					name    string
					time    pairTimePolicy
					values  pairValuePolicy
					current bool
				}{
					{"current-integer", separateTimes, separateValues, true},
					{"independent", separateTimes, separateValues, false}, {"time-only", equalTimes, separateValues, false},
					{"values-only", separateTimes, referenceValues, false}, {"both-forced", equalTimes, referenceValues, false},
					{"both-selected", equalTimes, sampledReferenceValues, false},
					{"packed-values", equalTimes, packedReferenceValues, false},
					{"packed-time", offsetTimes, separateValues, false},
					{"packed-both", offsetTimes, packedReferenceValues, false},
					{"current-packed-time", offsetTimes, separateValues, true},
					{"current-packed-both", offsetTimes, packedReferenceValues, true},
				} {
					t.Run(p.data.name+"/"+route.name, func(t *testing.T) {
						stamps, shared := p.timeRanges(route.time)
						var references int
						codec := pairedValuesCodec(rows, route.values, route.current, &references)
						captured := &zstdCapturedFrames{}
						disk := checkFramedProbe(t, codec, p.data, stamps, 0, filepath.Join(t.TempDir(), "paired.tsb"), captured)
						input := 0
						for _, frame := range captured.frames {
							input += len(frame)
						}
						timeBytes := timeStageSize(stamps)
						stage := input - timeBytes - 40*len(stamps)
						used := references
						cpu := measureCooperativeCost(t, rows*len(stamps), func() error {
							for _, f := range p.data.blocks {
								if _, err := codec.encode(f); err != nil {
									return err
								}
							}
							return nil
						})
						t.Logf("SHARED_COLUMNS %s %s rows=%d seed=%d tsb=%d time=%d values=%d frames=%d time_shared=%d shared_values=%d value_cpu=%.2f %s",
							p.data.name, route.name, rows, seed, disk, timeBytes, stage, len(captured.frames), shared, used, cpu, cooperativeTimingUnit)
					})
				}
			}
		}
	}
}
