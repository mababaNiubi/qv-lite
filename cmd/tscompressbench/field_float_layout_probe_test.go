package main

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

const fieldLayoutTileRows = 512
const (
	fieldBitGroups      xorPlaneLayout = xorSparseBitPlanes + 1
	fieldHighBytePlanes xorPlaneLayout = fieldBitGroups + 1
)

func TestFieldFloatLayouts(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI, ETT and NAB CSV directory")
	}
	// Fix the windows and layouts before running the compressor. Each pair
	// shares the same timestamps, null bitmap, logical blocks and byte budget.
	const rows = 4096
	work := readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", rows,
		[]fieldWindow{{"holdout", 8192}}, []string{"RH_1", "T6"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", rows,
		[]fieldWindow{{"holdout", 16384}}, []string{"HUFL"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ambient_temperature_system_failure.csv"), "nab-ambient", 3072,
		[]fieldWindow{{"independent", 1024}}, []string{"value"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			diskDir := t.TempDir()
			measure := func(codec floatProbeCodec) {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(diskDir, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
			xdmi := layeredCurrent(floatColumn, w.blocks[0].rows(), -1)
			xdmi.name = "current-xdmi-lossless"
			measure(xdmi)
			opts := columncodec.Options{Decimal: true, Places: 3, TileRows: fieldLayoutTileRows}
			switch {
			case strings.HasPrefix(w.name, "appliances-"):
				opts.Strategy = columncodec.TickRepairs
				measure(reviewColumnCodec("columncodec-tick-repairs", floatColumn, opts))
			case strings.HasPrefix(w.name, "ett2-"):
				opts.Strategy = columncodec.Binary32Rows
				measure(reviewColumnCodec("columncodec-binary32-rows", floatColumn, opts))
			}
			for _, method := range []struct {
				name   string
				layout xorPlaneLayout
				xor    bool
			}{
				{"raw-rows", xorRows, false}, {"raw-byte-planes", xorBytePlanes, false}, {"raw-bit-planes", xorBitPlanes, false},
				{"xor-rows", xorRows, true}, {"xor-byte-planes", xorBytePlanes, true}, {"xor-bit-planes", xorBitPlanes, true},
				{"raw-bit-groups-8", fieldBitGroups, false}, {"xor-bit-groups-8", fieldBitGroups, true},
				{"raw-high-byte-planes", fieldHighBytePlanes, false}, {"xor-high-byte-planes", fieldHighBytePlanes, true},
			} {
				measure(newFieldFloatLayout(method.name, method.layout, method.xor))
			}
		})
	}
}

// Exactly eight bytes per present value in all layouts. XOR starts from zero
// in each tile, so the first value takes one row without a separate seed.
func newFieldFloatLayout(name string, layout xorPlaneLayout, xor bool) floatProbeCodec {
	var scratch [fieldLayoutTileRows]uint64
	var out []byte
	var dst column
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		out = slices.Grow(out[:0], 8*len(f.words))
		for first := 0; first < len(f.words); first += fieldLayoutTileRows {
			words := f.words[first:min(first+fieldLayoutTileRows, len(f.words))]
			if layout == fieldHighBytePlanes {
				at := len(out)
				out = out[:at+8*len(words)]
				writeFieldHighBytes(out[at:], words, xor)
				continue
			}
			if xor {
				var prev uint64
				for i, word := range words {
					scratch[i] = word ^ prev
					prev = word
				}
				words = scratch[:len(words)]
			}
			switch layout {
			case xorBytePlanes:
				out = appendBytePlanes(out, words, 8)
			case xorBitPlanes, fieldBitGroups:
				// Keep a final group of fewer than eight rows without transpose.
				// Length and bit padding then cannot change the Zstd comparison.
				full := len(words) / 8 * 8
				if layout == fieldBitGroups {
					out = appendFieldBitGroups(out, words[:full])
				} else {
					at := len(out)
					out = out[:at+full*8]
					writeXORBitPlanes(out[at:], words[:full], full/8, ^uint64(0))
				}
				words = words[full:]
				fallthrough
			case xorRows:
				for _, word := range words {
					out = binary.LittleEndian.AppendUint64(out, word)
				}
			}
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows || len(b) != 8*rows {
			return column{}, errBlock
		}
		dst = dst.resize(rows)
		dst.kind = floatColumn
		for first := 0; first < rows; first += fieldLayoutTileRows {
			words := dst.words[first:min(first+fieldLayoutTileRows, rows)]
			data := b[:len(words)*8]
			b = b[len(data):]
			if layout == fieldHighBytePlanes {
				readFieldHighBytes(words, data, xor)
				continue
			}
			tail := words
			switch layout {
			case xorBytePlanes:
				clear(words)
				for plane := range 8 {
					for i, value := range data[plane*len(words) : (plane+1)*len(words)] {
						words[i] |= uint64(value) << (8 * plane)
					}
				}
				tail = nil
			case xorBitPlanes, fieldBitGroups:
				full := len(words) / 8 * 8
				if layout == fieldBitGroups {
					readFieldBitGroups(words[:full], data[:full*8])
				} else {
					readXORBitPlanes(words[:full], data[:full*8], full/8)
				}
				data, tail = data[full*8:], words[full:]
			}
			for i := range tail {
				tail[i] = binary.LittleEndian.Uint64(data[8*i:])
			}
			if xor {
				var prev uint64
				for i, residual := range words {
					prev ^= residual
					words[i] = prev
				}
			}
		}
		return dst, nil
	}}
}

// Move just the two bytes that contain the Float64 sign and exponent. Keep
// each six-byte mantissa suffix contiguous so Zstd can still match it.
func writeFieldHighBytes(out []byte, words []uint64, xor bool) {
	n := len(words)
	low := out[2*n:]
	var previous uint16
	for i, word := range words {
		head := uint16(word >> 48)
		encoded := head
		if xor {
			encoded ^= previous
			previous = head
		}
		out[i], out[n+i] = byte(encoded), byte(encoded>>8)
		binary.LittleEndian.PutUint32(low[i*6:], uint32(word))
		binary.LittleEndian.PutUint16(low[i*6+4:], uint16(word>>32))
	}
}

func readFieldHighBytes(words []uint64, data []byte, xor bool) {
	n := len(words)
	low := data[2*n:]
	var previous uint16
	for i := range words {
		head := uint16(data[i]) | uint16(data[n+i])<<8
		if xor {
			head ^= previous
			previous = head
		}
		words[i] = uint64(binary.LittleEndian.Uint32(low[i*6:])) |
			uint64(binary.LittleEndian.Uint16(low[i*6+4:]))<<32 | uint64(head)<<48
	}
}

// Eight rows form 64 complete plane bytes. Keep all 64 together before
// advancing to the next group, without resetting the predictor.
func appendFieldBitGroups(out []byte, words []uint64) []byte {
	for first := 0; first < len(words); first += 8 {
		group := words[first : first+8]
		for band := 0; band < 64; band += 8 {
			var matrix uint64
			for i, word := range group {
				matrix |= uint64(byte(word>>band)) << (8 * i)
			}
			out = binary.LittleEndian.AppendUint64(out, transposeEightBits(matrix))
		}
	}
	return out
}

func readFieldBitGroups(words []uint64, data []byte) {
	clear(words)
	for first := 0; first < len(words); first += 8 {
		group := words[first : first+8]
		for band := 0; band < 64; band += 8 {
			matrix := transposeEightBits(binary.LittleEndian.Uint64(data))
			data = data[8:]
			for i := range group {
				group[i] |= uint64(byte(matrix>>(8*i))) << band
			}
		}
	}
}

func TestFieldFloatLayoutRoundTrip(t *testing.T) {
	words := make([]uint64, fieldLayoutTileRows+7)
	for i := range words {
		words[i] = math.Float64bits(float64(i-19) / 3)
	}
	words[0], words[2], words[len(words)-2] = 1<<63, 0x7ff8000000000042, 0x7ff0000000000000
	f := fixture{column: column{kind: floatColumn, words: words}}
	for _, layout := range []xorPlaneLayout{xorRows, xorBytePlanes, xorBitPlanes, fieldBitGroups, fieldHighBytePlanes} {
		for _, xor := range []bool{false, true} {
			codec := newFieldFloatLayout("test", layout, xor)
			body, err := codec.encode(f)
			if err != nil || len(body) != len(words)*8 {
				t.Fatalf("layout %d, XOR %t produced %d bytes: %v", layout, xor, len(body), err)
			}
			decoded, err := codec.decode(body, len(words))
			if err != nil || !slices.Equal(words, decoded.words) {
				t.Fatalf("layout %d, XOR %t did not preserve the original words: %v", layout, xor, err)
			}
			if _, err := codec.decode(body[:len(body)-1], len(words)); err == nil {
				t.Fatal("accepted a truncated layout")
			}
		}
	}
}
