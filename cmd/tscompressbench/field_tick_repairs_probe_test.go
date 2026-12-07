package main

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

const fieldRepairTileRows = 512

func TestFieldColumnCodecTickRepairs(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI and NAB CSV directory")
	}
	const rows = 1536
	work := readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", rows,
		[]fieldWindow{{"reference", 8192}, {"holdout", 12288}}, []string{"RH_1", "T6"})
	// Select independent metrics by acquisition mechanism before inspecting
	// their distributions: ambient temperature and a cluster CPU average.
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ambient_temperature_system_failure.csv"), "nab-ambient", rows,
		[]fieldWindow{{"independent", 0}}, []string{"value"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "cpu_utilization_asg_misconfiguration.csv"), "nab-cpu", rows,
		[]fieldWindow{{"independent", 0}}, []string{"value"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			baseline := layeredWithNulls(fieldTickRepairFallback(), floatColumn)
			candidate := layeredWithNulls(reviewColumnCodec("columncodec-tick-repairs-512", floatColumn, columncodec.Options{
				Strategy: columncodec.TickRepairs, Decimal: true, Places: 3, TileRows: fieldRepairTileRows,
			}), floatColumn)
			var unchanged int
			for _, f := range w.blocks {
				before, err := baseline.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				after, err := candidate.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Equal(before, after) {
					unchanged++
				}
			}
			t.Logf("TICK_REPAIR_SELECTION %s byte_identical_blocks=%d/%d", w.name, unchanged, len(w.blocks))
			if unchanged == len(w.blocks) {
				for _, codec := range []floatProbeCodec{baseline, candidate} {
					cost := measureCooperativeCost(t, rows*len(w.blocks), func() error {
						for _, f := range w.blocks {
							if _, err := codec.encode(f); err != nil {
								return err
							}
						}
						return nil
					})
					t.Logf("TICK_REPAIR_STAGE_COST %s %s %.2f %s", w.name, codec.name, cost, cooperativeTimingUnit)
				}
			}
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			diskDir := t.TempDir()
			for _, codec := range []floatProbeCodec{baseline, candidate} {
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(diskDir, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

func TestFieldTickRepairs(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI CSV directory")
	}
	const rows = 1536
	work := readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", rows,
		[]fieldWindow{{"reference", 8192}, {"holdout", 12288}}, []string{"RH_1", "T6"})
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			diskDir := t.TempDir()
			xdmi := layeredCurrent(floatColumn, rows, -1)
			xdmi.name = "current-xdmi-lossless"
			for _, codec := range []floatProbeCodec{xdmi, fieldTickRepairFallback(), fieldTickRepairCodec(rows)} {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(diskDir, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

func fieldTickRepairFallback() floatProbeCodec {
	return reviewColumnCodec("columncodec-xor-rows-512", floatColumn, columncodec.Options{
		Strategy: columncodec.XORRowFallback, Decimal: true, Places: 3, TileRows: fieldRepairTileRows,
	})
}

// Each value is a decimal reference plus an exact difference in Float64 bit
// space. Repeated corrections share one byte ID. Zero always has ID zero.
func fieldTickRepairCodec(capacity int) floatProbeCodec {
	fallback := fieldTickRepairFallback()
	ticks := make([]uint64, capacity)
	var integerEncoder columncodec.Encoder
	var out, tickBytes, repairs []byte
	var table [256]uint64
	ids := make(map[uint64]byte, len(table))
	useFallback := func(f fixture) ([]byte, error) {
		body, err := fallback.encode(f)
		return append(append(out[:0], 0), body...), err
	}
	return floatProbeCodec{name: "tick-repair-dictionary-512", encode: func(f fixture) ([]byte, error) {
		repairs = repairs[:0]
		for first := 0; first < f.rows(); first += fieldRepairTileRows {
			end := min(first+fieldRepairTileRows, f.rows())
			clear(ids)
			var rowIDs [fieldRepairTileRows]byte
			for i, word := range f.words[first:end] {
				product := math.Float64frombits(word) * 1000
				if !(product > -0x1p62 && product < 0x1p62) {
					return useFallback(f)
				}
				q := uint64(int64(math.Round(product)))
				ticks[first+i] = q
				diff := word - fieldRepairTickWord(q)
				if diff == 0 {
					continue
				}
				id, exists := ids[diff]
				if !exists {
					if len(ids) == len(table)-1 {
						return useFallback(f)
					}
					id = byte(len(ids) + 1)
					ids[diff], table[id] = id, diff
				}
				rowIDs[i] = id
			}
			repairs = append(repairs, byte(len(ids)))
			if len(ids) != 0 {
				for _, diff := range table[1 : len(ids)+1] {
					repairs = binary.AppendUvarint(repairs, zigzagWord(diff))
				}
				repairs = append(repairs, rowIDs[:end-first]...)
			}
		}
		var err error
		tickBytes, err = integerEncoder.Append(tickBytes[:0], columncodec.Column{
			Kind: columncodec.Int64, Words: ticks[:f.rows()],
		}, columncodec.Options{TileRows: fieldRepairTileRows})
		if err != nil {
			return nil, err
		}
		out = binary.AppendUvarint(append(out[:0], 1), uint64(len(tickBytes)))
		if len(out)+len(tickBytes)+len(repairs) >= 1+8*f.rows() {
			return useFallback(f)
		}
		out = append(out, tickBytes...)
		out = append(out, repairs...)
		return out, nil
	}, decode: func(payload []byte, rows int) (column, error) {
		r := byteReader{b: payload}
		switch r.octet() {
		case 0:
			if r.err == nil {
				return fallback.decode(r.b, rows)
			}
			return column{}, errBlock
		case 1:
		default:
			return column{}, errBlock
		}
		size := r.uvarint()
		if r.err != nil || size > uint64(len(r.b)) {
			return column{}, errBlock
		}
		base, err := columncodec.Decode(r.take(int(size)))
		if err != nil || base.Kind != columncodec.Int64 || base.Rows() != rows || base.Valid != nil {
			return column{}, errBlock
		}
		var table [256]uint64
		for first := 0; first < rows; first += fieldRepairTileRows {
			end := min(first+fieldRepairTileRows, rows)
			count := int(r.octet())
			for i := 1; i <= count; i++ {
				code := r.uvarint()
				table[i] = (code >> 1) ^ -(code & 1)
			}
			var rowIDs []byte
			if count != 0 {
				rowIDs = r.take(end - first)
			}
			if r.err != nil {
				return column{}, errBlock
			}
			for i, q := range base.Words[first:end] {
				var id byte
				if count != 0 {
					id = rowIDs[i]
					if int(id) > count {
						return column{}, errBlock
					}
				}
				base.Words[first+i] = fieldRepairTickWord(q) + table[id]
			}
		}
		if len(r.b) != 0 {
			return column{}, errBlock
		}
		return column{kind: floatColumn, words: base.Words}, nil
	}}
}

func fieldRepairTickWord(tick uint64) uint64 {
	return math.Float64bits(float64(int64(tick)) / 1000)
}
