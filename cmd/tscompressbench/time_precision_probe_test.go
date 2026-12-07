package main

import (
	"encoding/binary"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

const (
	clockTick         = int64(time.Millisecond)
	splitProbeTimeTag = byte(0xf0)
)

// Encode the time on a millisecond grid with the existing encoder. Preserve
// every off-grid nanosecond in a separate stream of row gaps and remainders.
// This trial chooses on first-stage bytes. The complete file is measured below.
func splitProbeTimes(w workload, original []probeTimeRange) ([]probeTimeRange, int, error) {
	ranges := slices.Clone(original)
	encoder := tsdb.NewTimeEncoder(w.blocks[0].rows())
	var patches []byte
	splitBlocks := 0
	for i, f := range w.blocks {
		encoder.Reset()
		patches = patches[:0]
		previous := -1
		patchCount := 0
		for row, stamp := range f.times {
			remainder := stamp % clockTick
			encoder.Write(stamp - remainder)
			if remainder != 0 {
				patches = binary.AppendUvarint(patches, uint64(row-previous))
				patches = binary.AppendVarint(patches, remainder)
				previous = row
				patchCount++
			}
		}
		if len(patches) == 0 || len(patches) >= len(original[i].payload) {
			continue
		}
		base, err := encoder.Bytes()
		if err != nil {
			return nil, 0, err
		}
		payload := binary.AppendUvarint([]byte{splitProbeTimeTag}, uint64(len(base)))
		payload = binary.AppendUvarint(payload, uint64(patchCount))
		if len(payload)+len(base)+len(patches) < len(original[i].payload) {
			ranges[i].payload = append(append(payload, base...), patches...)
			splitBlocks++
		}
	}
	return ranges, splitBlocks, nil
}

func readSplitProbeTimes(payload []byte, dst []int64) error {
	baseLen, n := binary.Uvarint(payload)
	if n <= 0 {
		return errBlock
	}
	patchCount, countBytes := binary.Uvarint(payload[n:])
	if countBytes <= 0 || patchCount == 0 || patchCount > uint64(len(dst)) {
		return errBlock
	}
	baseStart := n + countBytes
	if baseLen == 0 || baseLen >= uint64(len(payload)-baseStart) {
		return errBlock
	}
	baseEnd := baseStart + int(baseLen)
	if err := readCurrentProbeTimes(payload[baseStart:baseEnd], dst); err != nil {
		return err
	}
	row, rest := -1, payload[baseEnd:]
	for range patchCount {
		gap, gapBytes := binary.Uvarint(rest)
		if gapBytes <= 0 || gap == 0 || gap > uint64(len(dst)-1-row) {
			return errBlock
		}
		row += int(gap)
		remainder, remainderBytes := binary.Varint(rest[gapBytes:])
		if remainderBytes <= 0 || remainder == 0 || remainder <= -clockTick || remainder >= clockTick {
			return errBlock
		}
		base := dst[row]
		stamp := base + remainder
		if stamp%clockTick != remainder || stamp-remainder != base {
			return errBlock
		}
		dst[row] = stamp
		rest = rest[gapBytes+remainderBytes:]
	}
	if len(rest) != 0 {
		return errBlock
	}
	return nil
}

func withMixedPrecisionClock(w workload) workload {
	w = withMillisecondClock(w, false)
	rng := rand.New(rand.NewPCG(25643, 19173))
	for _, f := range w.blocks {
		for row := range f.times {
			if rng.IntN(89) == 0 {
				f.times[row] += 1 + rng.Int64N(clockTick-1)
			}
		}
	}
	return w
}

func timeStageSize(ranges []probeTimeRange) (total int) {
	for _, stamp := range ranges {
		total += len(stamp.payload)
	}
	return total
}

func TestTimestampPrecisionPilot(t *testing.T) {
	if os.Getenv("QV_COMPRESSION_ATTRIBUTION") != "1" {
		t.Skip("set QV_COMPRESSION_ATTRIBUTION=1 for the sparse timestamp precision pilot")
	}
	const rows = 16_384
	type comparison struct {
		name string
		data workload
	}
	for _, w := range counterExceptionWorkloads(rows) {
		if w.name != "irregular-pulses" && w.name != "brief-flow-surge" && w.name != "repeat-batch-cycle" {
			continue
		}
		for _, trial := range []comparison{
			{"source-clock", w},
			{"millisecond-clock", withMillisecondClock(w, false)},
			{"one-off-grid-per-block", withMillisecondClock(w, true)},
			{"mixed-precision-clock", withMixedPrecisionClock(w)},
		} {
			t.Run(w.name+"/"+trial.name, func(t *testing.T) {
				original, step, err := floatProbeTimes(trial.data)
				if err != nil {
					t.Fatal(err)
				}
				candidate, splitBlocks, err := splitProbeTimes(trial.data, original)
				if err != nil {
					t.Fatal(err)
				}
				for _, stamp := range candidate {
					if stamp.payload[0] == splitProbeTimeTag &&
						readProbeTimes(stamp.payload[:len(stamp.payload)-1], make([]int64, rows)) == nil {
						t.Fatal("accepted a truncated timestamp remainder")
					}
				}
				dir := t.TempDir()
				codec := layeredCurrent(integerColumn, rows, -1)
				compressor := tsdb.ZstdCompressor{}
				before := checkFramedProbe(t, codec, trial.data, original, step, filepath.Join(dir, "current.tsb"), compressor)
				after := checkFramedProbe(t, codec, trial.data, candidate, step, filepath.Join(dir, "split-time.tsb"), compressor)
				t.Logf("TIME_PRECISION %s %s time_stage=%d->%d file=%d->%d split_blocks=%d/%d",
					w.name, trial.name, timeStageSize(original), timeStageSize(candidate), before, after, splitBlocks, len(original))
			})
		}
	}
}
