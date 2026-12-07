package main

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

const fieldTileRows = 4096

type fieldWindow struct {
	name  string
	start int
}

// A window is two contiguous source blocks. Offset selection happens before
// reading the values; timestamps and missing measurements stay on their rows.
func readFieldFloatWork(t *testing.T, path, source string, rows int, windows []fieldWindow, names []string) []workload {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.ReuseRecord = true
	if source == "power" {
		r.Comma = ';'
	}
	header, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	index := make(map[string]int, len(header))
	for i, name := range header {
		index[name] = i
	}
	fields := make([]int, len(names))
	for i, name := range names {
		column, ok := index[name]
		if !ok {
			t.Fatalf("%s missing field %q", path, name)
		}
		fields[i] = column
	}
	const blocks = 2
	var times []int64
	columns := make([]column, len(fields))
	var out []workload
	current, read := 0, 0
	for i := 0; current < len(windows); i++ {
		row, err := r.Read()
		if errors.Is(err, io.EOF) {
			t.Fatalf("%s ended before collecting %s at source row %d", path, windows[current].name, i)
		}
		if err != nil {
			t.Fatalf("%s row %d: %v", path, i, err)
		}
		window := windows[current]
		if i < window.start {
			continue
		}
		if read == 0 {
			for _, name := range names {
				out = append(out, workload{name: source + "-" + name + "-" + window.name})
			}
		}
		pos := read % rows
		if pos == 0 {
			times = make([]int64, rows)
			for j := range columns {
				columns[j] = (column{kind: floatColumn}).resize(rows)
				columns[j].valid = make([]byte, (rows+7)/8)
			}
		}
		// UTC is a fixed interpretation of unzoned labels, without DST
		// normalization. The NDBC exporter supplies actual UTC labels.
		var stamp time.Time
		if source == "power" {
			stamp, err = time.Parse("2/1/2006 15:04:05", row[0]+" "+row[1])
		} else {
			stamp, err = time.Parse("2006-01-02 15:04:05", row[0])
		}
		if err != nil {
			t.Fatalf("%s row %d timestamp: %v", path, i, err)
		}
		times[pos] = stamp.UnixNano()
		for j, field := range fields {
			raw := strings.TrimSpace(row[field])
			if raw == "" || raw == "?" {
				continue
			}
			value, err := strconv.ParseFloat(raw, 64)
			if err != nil {
				t.Fatalf("%s row %d field %s: %v", path, i, names[j], err)
			}
			columns[j].valid[pos/8] |= byte(1 << (pos % 8))
			columns[j].words[pos] = math.Float64bits(value)
		}
		read++
		if read%rows == 0 {
			for j, values := range columns {
				block := prepare(values)
				block.times = times
				w := &out[len(out)-len(fields)+j]
				w.blocks = append(w.blocks, block)
			}
		}
		if read == rows*blocks {
			current++
			read = 0
		}
	}
	return out
}

func fieldGridCounts(w workload) (rows, valid, exact, grid int) {
	var fits [4]int
	for _, block := range w.blocks {
		rows += block.rows()
		for i, word := range block.words {
			if block.isValid(i) {
				valid++
				for scale := range fits {
					if _, ok := scaledWord(word, decimalScales[scale]); ok {
						fits[scale]++
					}
				}
			}
		}
	}
	grid = -1
	for scale, count := range fits {
		if count == valid {
			grid = scale
			break
		}
	}
	return rows, valid, fits[3], grid
}

func fieldFloatCodecs(rows, grid int) []floatProbeCodec {
	lossless := layeredCurrent(floatColumn, rows, -1)
	lossless.name = "xdmi-lossless"
	auto := layeredCurrent(floatColumn, rows, 0)
	auto.name = "xdmi-auto-precision"
	scale := uint8(3) // trial scale if there is no exact grid
	if grid >= 0 {
		scale = uint8(grid)
	}
	codecs := []floatProbeCodec{
		lossless,
		auto,
		newFloatFrontTailCodec("xor-rows", scale, fieldTileRows, frontTailUncut, false),
		newFloatFrontTailCodec("xor-planes", scale, fieldTileRows, frontTailUncut, true),
		newFloatFrontTailCodec("split-tail-rows", scale, fieldTileRows, frontTailXDMI, false),
		newFloatFrontTailCodec("split-tail-planes", scale, fieldTileRows, frontTailXDMI, true),
		newXORWidthProbe(false),
		newXORWidthProbe(true),
		reviewColumnCodec("columncodec-auto", floatColumn, columncodec.Options{Decimal: true, Places: scale, TileRows: fieldTileRows}),
	}
	if grid >= 0 {
		exact := layeredCurrent(floatColumn, rows, grid)
		exact.name = "xdmi-exact-grid"
		codecs = append(codecs, exact, fieldExactTicks(rows, scale))
	}
	return codecs
}

func fieldExactTicks(rows int, scale uint8) floatProbeCodec {
	encoder := tsdb.NewIntegerEncoder(rows)
	var decoder tsdb.IntegerDecoder
	return floatProbeCodec{
		name: "exact-ticks-simple8b",
		encode: func(f fixture) ([]byte, error) {
			return encodeFieldTicks(encoder, f.words, scale)
		},
		decode: func(data []byte, rows int) (column, error) {
			return decodeFieldTicks(&decoder, data, rows)
		},
	}
}

func encodeFieldTicks(encoder *tsdb.IntegerEncoder, words []uint64, scale uint8) ([]byte, error) {
	body, err := encodeProbeIntegers(encoder, words, scale)
	return append([]byte{scale}, body...), err
}

func decodeFieldTicks(decoder *tsdb.IntegerDecoder, data []byte, rows int) (column, error) {
	if len(data) < 2 || int(data[0]) >= len(decimalScales) {
		return column{}, errBlock
	}
	decoder.SetBytes(data[1:])
	return readFloatProbe(decoder, rows, func(v variant.Variant) float64 {
		word, _ := v.AsInt64()
		return float64(word) / decimalScales[data[0]]
	})
}

// A spaced sample proposes a scale. Every value must round-trip through
// that scale; otherwise keep the exact XORs for the entire valid run.
func selectedFieldCodec(rows int) floatProbeCodec {
	encoder := tsdb.NewIntegerEncoder(rows)
	var decoder tsdb.IntegerDecoder
	xor := newXORWidthProbe(true)
	return floatProbeCodec{
		name: "selected-exact-grid-or-xor",
		encode: func(f fixture) ([]byte, error) {
			scale := uint8(0)
			for row := 0; row < f.rows() && scale <= 3; row += max(1, f.rows()/32) {
				for scale <= 3 {
					if _, exact := scaledWord(f.words[row], decimalScales[scale]); exact {
						break
					}
					scale++
				}
			}
			if scale <= 3 {
				if data, err := encodeFieldTicks(encoder, f.words, scale); err == nil {
					return append([]byte{0}, data...), nil
				}
			}
			data, err := xor.encode(f)
			return append([]byte{1}, data...), err
		},
		decode: func(data []byte, rows int) (column, error) {
			if len(data) == 0 {
				return column{}, errBlock
			}
			switch data[0] {
			case 0:
				return decodeFieldTicks(&decoder, data[1:], rows)
			case 1:
				return xor.decode(data[1:], rows)
			default:
				return column{}, errBlock
			}
		},
	}
}

func TestFieldFloatBlockFile(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the directory containing the original UCI text and CSV")
	}
	// Power: first window, the repository's documented 2007-04-28 missing
	// interval, then a distant window near the end. Appliances: first and last.
	holdout := os.Getenv("QV_FIELD_HOLDOUT") == "1"
	powerWindows := []fieldWindow{{"early", 0}, {"gap", 184320}, {"late", 2_000_000}}
	applianceWindows := []fieldWindow{{"early", 0}, {"late", 19_735 - 2*fieldTileRows}}
	applianceRows := fieldTileRows
	if holdout {
		powerWindows = []fieldWindow{{"holdout", 1_000_000}}
		applianceWindows = []fieldWindow{{"holdout", 2 * fieldTileRows}}
		applianceRows = 1536 // the unused middle of this dataset has 3,351 rows
	}
	work := readFieldFloatWork(t, filepath.Join(dir, "household_power_consumption.txt"), "power", fieldTileRows,
		powerWindows,
		[]string{"Global_active_power", "Global_reactive_power", "Voltage", "Global_intensity"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", applianceRows,
		applianceWindows,
		[]string{"T1", "RH_1", "T6"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			rows, valid, exact, grid := fieldGridCounts(w)
			blockRows := w.blocks[0].rows()
			t.Logf("FIELD_FLOAT %s rows=%d missing=%d exact_milli=%d/%d exact_scale=%d first=%s last=%s",
				w.name, rows, rows-valid, exact, valid, grid,
				time.Unix(0, w.blocks[0].times[0]).UTC(), time.Unix(0, w.blocks[len(w.blocks)-1].times[blockRows-1]).UTC())
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			paths := t.TempDir()
			codecs := fieldFloatCodecs(blockRows, grid)
			if holdout {
				codecs = append(codecs, selectedFieldCodec(blockRows))
			}
			for _, codec := range codecs {
				if holdout && (codec.name == "xor-planes" || strings.HasPrefix(codec.name, "split-tail-")) {
					continue
				}
				// Every route shares the same real missing-row bitmap and
				// restart at each contiguous run of present values.
				codec = layeredWithNulls(codec, floatColumn)
				if codec.name == "xdmi-auto-precision" {
					if err := checkFieldValueRoundTrip(w, codec); err != nil {
						t.Logf("FIELD_ROUTE_SKIP %s %s fails exact readback: %v", w.name, codec.name, err)
						continue
					}
				}
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(paths, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

func checkFieldValueRoundTrip(w workload, codec floatProbeCodec) error {
	for i, f := range w.blocks {
		payload, err := codec.encode(f)
		if err != nil {
			return err
		}
		decoded, err := codec.decode(payload, f.rows())
		if err != nil {
			return err
		}
		if _, err := compare(f.column, decoded, false); err != nil {
			return fmt.Errorf("block %d: %w", i, err)
		}
	}
	return nil
}

func logFieldDecodeCost(t *testing.T, w workload, codec floatProbeCodec) {
	t.Helper()
	encoded := make([][]byte, len(w.blocks))
	for i, f := range w.blocks {
		data, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		encoded[i] = bytes.Clone(data)
	}
	rows := len(w.blocks) * w.blocks[0].rows()
	cpu := measureCooperativeCost(t, rows, func() error {
		for i, b := range encoded {
			got, err := codec.decode(b, w.blocks[i].rows())
			if err != nil || got.rows() != w.blocks[i].rows() {
				return fmt.Errorf("decode timing %s: %v", codec.name, err)
			}
		}
		return nil
	})
	t.Logf("FIELD_DECODE %s %s %.2f %s", w.name, codec.name, cpu, cooperativeTimingUnit)
}
