package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

func TestXORBitPlaneProbe(t *testing.T) {
	if os.Getenv("QV_XOR_BITPLANE_PROBE") != "1" {
		t.Skip("set QV_XOR_BITPLANE_PROBE=1 to run the XOR bit-plane probe")
	}
	const blocks, seed = 3, 42
	precisions := map[string]uint8{
		"app_temperature_clean": 1, "app_temperature_noisy": 1,
		"app_grid_frequency_noisy": 3, "app_grid_voltage_waveform": 1,
		"app_grid_current_waveform": 3, "app_stock_price_float": 2,
		"app_trend_noisy": 3, "app_sine_clean": 0, "app_sine_noisy": 0,
	}
	short := []string{"app_grid_current_waveform", "app_grid_frequency_noisy", "app_sine_noisy", "app_stock_price_float"}
	for _, rows := range []int{127, 16384} {
		work := applicationWorkloads(rows, blocks, seed, func(name string) bool {
			_, ok := precisions[name]
			return ok && (rows > 127 || slices.Contains(short, name))
		})
		if rows > 127 {
			work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
		}
		for _, w := range work {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				precision := precisions[w.name]
				var enc tsdb.Encoder = &tsdb.ZFloatEncoder{}
				if precision != 0 {
					enc = tsdb.NewFloatEncoder(precision, rows)
				} else {
					precision = 3
				}
				codecs := []floatProbeCodec{
					floatAblationXDMI(enc, "current"),
					newXORPlaneCodec("xor-rows", xorRows, false, precision, 4096),
					newXORPlaneCodec("xor-byte-planes", xorBytePlanes, false, precision, 4096),
					newXORPlaneCodec("xor-bit-planes", xorBitPlanes, false, precision, 4096),
					newXORPlaneCodec("xor-bit-planes-512", xorBitPlanes, false, precision, 512),
					newXORPlaneCodec("xor-omit-zero-planes", xorSparseBitPlanes, false, precision, 4096),
					newXORPlaneCodec("erase-xor-byte-planes", xorBytePlanes, true, precision, 4096),
					newXORPlaneCodec("erase-xor-bit-planes", xorBitPlanes, true, precision, 4096),
					newXORPlaneCodec("erase-xor-omit-zero-planes", xorSparseBitPlanes, true, precision, 4096),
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

type xorPlaneLayout byte

const (
	xorRows xorPlaneLayout = iota
	xorBytePlanes
	xorBitPlanes
	xorSparseBitPlanes
)

// A tile stores the first word, an optional plane mask, then the XOR body.
// Each bit plane occupies ceil(rows/8) bytes, in low-to-high plane order.
func newXORPlaneCodec(name string, layout xorPlaneLayout, erase bool, precision uint8, tileRows int) floatProbeCodec {
	var out, transpose []byte
	var scratch []uint64
	var decoded column
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		out = append(out[:0], precision)
		var mask []byte
		if erase {
			out = append(out, make([]byte, (f.rows()+7)/8)...)
			mask = out[1:]
		}
		normalize := newMantissaErase(precision)
		for start := 0; start < f.rows(); start += tileRows {
			words := f.words[start:min(start+tileRows, f.rows())]
			scratch = grow(scratch, len(words))
			var previous, activePlanes uint64
			for i, word := range words {
				if erase {
					normalized := normalize.apply(word)
					if normalized != word {
						row := start + i
						mask[row/8] |= 1 << (row % 8)
					}
					word = normalized
				}
				if i == 0 {
					out = binary.LittleEndian.AppendUint64(out, word)
					previous = word
				}
				scratch[i] = word ^ previous
				previous = word
				activePlanes |= scratch[i]
			}
			switch layout {
			case xorRows:
				for _, r := range scratch {
					out = binary.LittleEndian.AppendUint64(out, r)
				}
			case xorBytePlanes:
				out = appendBytePlanes(out, scratch, 8)
			case xorBitPlanes, xorSparseBitPlanes:
				stride := (len(words) + 7) / 8
				if layout == xorBitPlanes {
					activePlanes = ^uint64(0)
				} else {
					out = binary.LittleEndian.AppendUint64(out, activePlanes)
				}
				start := len(out)
				size := bits.OnesCount64(activePlanes) * stride
				out = slices.Grow(out, size)[:start+size]
				writeXORBitPlanes(out[start:], scratch, stride, activePlanes)
			}
		}
		// The bitmap may point to the old backing array after appending tiles.
		copy(out[1:], mask)
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		r := byteReader{b: b}
		p := r.octet()
		if rows < 1 || rows > maxRows || int(p) >= len(decimalScales) {
			return column{}, errBlock
		}
		var mask []byte
		if erase {
			mask = r.take((rows + 7) / 8)
			if mask == nil {
				return column{}, errBlock
			}
		}
		normalize := newMantissaErase(p)
		decoded.kind = floatColumn
		decoded = decoded.resize(rows)
		for start := 0; start < rows; start += tileRows {
			tile := decoded.words[start:min(start+tileRows, rows)]
			previous := r.word()
			switch layout {
			case xorRows:
				for i := range tile {
					tile[i] = r.word()
				}
			case xorBytePlanes:
				clear(tile)
				for plane := 0; plane < 8; plane++ {
					for i, b := range r.take(len(tile)) {
						tile[i] |= uint64(b) << (8 * plane)
					}
				}
			case xorBitPlanes, xorSparseBitPlanes:
				stride := (len(tile) + 7) / 8
				var data []byte
				if layout == xorBitPlanes {
					data = r.take(64 * stride)
					if data == nil {
						return column{}, errBlock
					}
				} else {
					active := r.word()
					transpose = grow(transpose, 64*stride)
					clear(transpose)
					for plane := 0; plane < 64; plane++ {
						if active&(uint64(1)<<plane) != 0 {
							copy(transpose[plane*stride:], r.take(stride))
						}
					}
					data = transpose
				}
				readXORBitPlanes(tile, data, stride)
			}
			if r.err != nil || tile[0] != 0 {
				return column{}, errBlock
			}
			for i, residual := range tile {
				previous ^= residual
				tile[i] = previous
				row := start + i
				if erase && mask[row/8]&(1<<(row%8)) != 0 {
					tile[i] = normalize.restore(previous)
				}
			}
		}
		if len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

// Swap the off-diagonal bit groups of an 8-by-8 matrix. A second transpose
// is the inverse and uses the same operation.
func transposeEightBits(x uint64) uint64 {
	t := (x ^ (x >> 7)) & 0x00aa00aa00aa00aa
	x ^= t ^ (t << 7)
	t = (x ^ (x >> 14)) & 0x0000cccc0000cccc
	x ^= t ^ (t << 14)
	t = (x ^ (x >> 28)) & 0x00000000f0f0f0f0
	return x ^ t ^ (t << 28)
}

func writeXORBitPlanes(out []byte, words []uint64, stride int, active uint64) {
	for firstPlane := 0; firstPlane < 64; firstPlane += 8 {
		band := byte(active >> firstPlane)
		if band == 0 {
			continue
		}
		var shifts [8]uint
		count := 0
		for band != 0 {
			shifts[count] = uint(8 * bits.TrailingZeros8(band))
			count++
			band &= band - 1
		}
		for start := 0; start < len(words); start += 8 {
			chunk := words[start:min(start+8, len(words))]
			var matrix uint64
			for i, word := range chunk {
				matrix |= uint64(byte(word>>firstPlane)) << (8 * i)
			}
			matrix = transposeEightBits(matrix)
			for plane, shift := range shifts[:count] {
				out[plane*stride+start/8] = byte(matrix >> shift)
			}
		}
		out = out[count*stride:]
	}
}

func readXORBitPlanes(words []uint64, data []byte, stride int) {
	clear(words)
	for start := 0; start < len(words); start += 8 {
		chunk := words[start:min(start+8, len(words))]
		for firstPlane := 0; firstPlane < 64; firstPlane += 8 {
			var matrix uint64
			for bit := 0; bit < 8; bit++ {
				matrix |= uint64(data[(firstPlane+bit)*stride+start/8]) << (8 * bit)
			}
			matrix = transposeEightBits(matrix)
			for i := range chunk {
				chunk[i] |= uint64(byte(matrix>>(8*i))) << firstPlane
			}
		}
	}
}

func TestXORBitPlaneExactRoundTrip(t *testing.T) {
	for row := 0; row < 8; row++ {
		for bit := 0; bit < 8; bit++ {
			if got := transposeEightBits(uint64(1) << (8*row + bit)); got != uint64(1)<<(8*bit+row) {
				t.Fatalf("transpose row %d, bit %d: %#x", row, bit, got)
			}
		}
	}
	values := []uint64{
		math.Float64bits(11.21), math.Float64bits(-11.21),
		math.Float64bits(math.Nextafter(11.21, math.Inf(1))),
		math.Float64bits(math.Copysign(0, -1)),
		math.Float64bits(math.SmallestNonzeroFloat64), math.Float64bits(math.MaxFloat64),
		math.Float64bits(math.Inf(1)), 0x7ff8000000000042,
	}
	for _, rows := range []int{1, 3, 8, 9, 127, 4097} {
		f := fixture{column: column{kind: floatColumn, words: make([]uint64, rows)}}
		for i := range f.words {
			f.words[i] = values[i%len(values)]
		}
		for layout := xorRows; layout <= xorSparseBitPlanes; layout++ {
			for _, erase := range []bool{false, true} {
				p := newXORPlaneCodec("test", layout, erase, 2, 4096)
				b, err := p.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				got, err := p.decode(b, rows)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := compare(f.column, got, false); err != nil {
					t.Fatalf("layout %d, rows %d, erase %t: %v", layout, rows, erase, err)
				}
				if _, err := p.decode(b[:len(b)-1], rows); err == nil {
					t.Fatalf("layout %d accepted truncated tile", layout)
				}
			}
		}
	}
}
