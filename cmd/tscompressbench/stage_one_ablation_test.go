package main

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

// Vary one stage-one operation at a time. The outer compressor, timestamps,
// segment headers, file framing and commit cadence come from checkFramedFloat.
func TestStageOneAblation(t *testing.T) {
	if os.Getenv("QV_STAGE_ONE_ABLATION") != "1" {
		t.Skip("set QV_STAGE_ONE_ABLATION=1 to run the stage-one ablation")
	}
	precisions := map[string]int{
		"app_temperature_clean": 1, "app_temperature_noisy": 1,
		"app_grid_frequency_noisy": 3, "app_grid_current_waveform": 3,
		"app_grid_voltage_waveform": 1, "app_grid_active_power": 0,
		"app_stock_price_float": 2, "app_trend_noisy": 3,
		"app_sine_clean": 3, "app_sine_noisy": 3,
	}
	const rows, blocks, seed = 16384, 3, 42
	work := applicationWorkloads(rows, blocks, seed, func(name string) bool {
		_, ok := precisions[name]
		return ok
	})
	work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			prec, known := precisions[w.name]
			if !known {
				prec = 3
			}
			codecs := []floatProbeCodec{floatAblationXDMI(&tsdb.ZFloatEncoder{}, "xdmi-lossless")}
			if known && prec > 0 && w.name != "app_sine_clean" && w.name != "app_sine_noisy" {
				codecs = append(codecs, floatAblationXDMI(tsdb.NewFloatEncoder(uint8(prec), rows), "xdmi-source-precision"))
			}
			modes := []struct {
				name string
				stageOneAblationMode
			}{
				{"raw-rows", stageOneAblationMode{}},
				{"raw-planes", stageOneAblationMode{planes: true}},
				{"d2-rows", stageOneAblationMode{delta: true}},
				{"d2-planes", stageOneAblationMode{delta: true, planes: true}},
				{"erase-raw-rows", stageOneAblationMode{erase: true}},
				{"erase-raw-planes", stageOneAblationMode{erase: true, planes: true}},
				{"erase-d2-rows", stageOneAblationMode{erase: true, delta: true}},
				{"erase-d2-planes", stageOneAblationMode{erase: true, delta: true, planes: true}},
				{"d2-pfor-planes", stageOneAblationMode{delta: true, planes: true, patch: true}},
			}
			var pfor *stageOneAblation
			for _, mode := range modes {
				p := &stageOneAblation{mode: mode.stageOneAblationMode, precision: byte(prec)}
				codecs = append(codecs, floatProbeCodec{name: mode.name, encode: p.encode, decode: p.decode})
				if mode.patch {
					pfor = p
				}
			}
			dir := t.TempDir()
			for _, codec := range codecs {
				disk := checkFramedFloat(t, codec, w, filepath.Join(dir, codec.name+".tsb"))
				var encoded [][]byte
				var stageOneBytes, patchCount int
				for _, f := range w.blocks {
					b, err := codec.encode(f)
					if err != nil {
						t.Fatal(err)
					}
					stageOneBytes += len(b)
					if codec.name == "d2-pfor-planes" {
						patchCount += len(pfor.patch) / 10
					}
					encoded = append(encoded, bytes.Clone(b))
				}
				const count = rows * blocks
				encNS, err := measure(3, 30*time.Millisecond, count, func() error {
					for _, f := range w.blocks {
						if _, err := codec.encode(f); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				decNS, err := measure(3, 30*time.Millisecond, count, func() error {
					for _, b := range encoded {
						if _, err := codec.decode(b, rows); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("STAGE_ONE %s %s %d %.3f %d %.3f %.2f %.2f %d", w.name, codec.name,
					stageOneBytes, float64(stageOneBytes)/count, disk, float64(disk)/count, encNS, decNS, patchCount)
			}
			erase := newMantissaErase(byte(prec))
			changed := 0
			for _, block := range w.blocks {
				for _, w := range block.words {
					if erase.apply(w) != w {
						changed++
					}
				}
			}
			t.Logf("ERASE_COVERAGE %s %d %d %d", w.name, prec, changed, rows*blocks)
		})
	}
}

func floatAblationXDMI(enc tsdb.Encoder, name string) floatProbeCodec {
	var dec tsdb.FloatDecoder
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		enc.Reset()
		for _, v := range f.boxed {
			enc.Write(v)
		}
		return enc.Bytes()
	}, decode: func(b []byte, rows int) (column, error) {
		dec.SetBytes(b)
		return readFloatProbe(&dec, rows, func(v variant.Variant) float64 {
			x, _ := v.AsFloat64()
			return x
		})
	}}
}

func stageOneNoiseWorkloads(rows, blocks int, seed uint64) []workload {
	rng := rand.New(rand.NewPCG(seed, 207))
	var out []workload
	for _, name := range []string{"mixed_precision", "sparse_spikes", "white_noise"} {
		w := workload{name: name}
		for block := 0; block < blocks; block++ {
			c := (column{kind: floatColumn}).resize(rows)
			for i := range c.words {
				row := block*rows + i
				switch name {
				case "mixed_precision":
					x := 50.1 + 0.15*math.Sin(float64(row)/120) + 0.003*rng.NormFloat64()
					c.words[i] = decimalReading(x, 1000)
					if row%19 == 0 {
						c.words[i] = math.Float64bits(x)
					}
				case "sparse_spikes":
					// A narrow second difference with a sparse impulse that
					// reaches the current and next two residuals.
					c.words[i] = math.Float64bits(1) + uint64(row*4+row%11)
					if row%521 == 200 {
						c.words[i] = math.Float64bits(19 + rng.Float64())
					}
				case "white_noise":
					c.words[i] = math.Float64bits(rng.NormFloat64())
				}
			}
			w.blocks = append(w.blocks, prepare(c))
		}
		out = append(out, w)
	}
	return out
}

func TestStageOneMantissaExactRoundTrip(t *testing.T) {
	bits := []uint64{
		math.Float64bits(11.21), math.Float64bits(-11.21),
		math.Float64bits(math.Nextafter(11.21, math.Inf(1))),
		math.Float64bits(131072.1), math.Float64bits(math.Nextafter(131072.1, 0)),
		math.Float64bits(15.999), math.Float64bits(16.001),
		math.Float64bits(0), math.Float64bits(math.Copysign(0, -1)),
		math.Float64bits(math.SmallestNonzeroFloat64), math.Float64bits(math.MaxFloat64),
		math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1)), 0x7ff8000000000042,
	}
	f := fixture{column: column{kind: floatColumn, words: make([]uint64, ablationTileRows+3)}}
	for i := range f.words {
		f.words[i] = bits[i%len(bits)]
	}
	erase := newMantissaErase(2)
	if erase.apply(bits[0]) == bits[0] || erase.apply(bits[2]) != bits[2] {
		t.Fatal("fixture must exercise both erasure and passthrough")
	}
	for precision := range decimalScales {
		p := stageOneAblation{mode: stageOneAblationMode{erase: true, delta: true, planes: true}, precision: byte(precision)}
		payload, err := p.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		got, err := p.decode(payload, f.rows())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compare(f.column, got, false); err != nil {
			t.Fatalf("precision %d: %v", precision, err)
		}
	}
}

type stageOneAblationMode struct {
	erase, delta, planes, patch bool
}

const ablationTileRows = 4096

type stageOneAblation struct {
	mode      stageOneAblationMode
	precision byte
	output    column
	values    []uint64
	residuals []uint64
	control   []byte
	main      []byte
	patch     []byte
	block     []byte
}

type mantissaErase struct {
	scale   float64
	quantum int
}

func newMantissaErase(precision byte) mantissaErase {
	scale := decimalScales[precision]
	// A downward power of two conservatively bounds the truncation step.
	_, exponent := math.Frexp(0.5 / scale)
	return mantissaErase{scale: scale, quantum: exponent - 1}
}

func (e mantissaErase) restore(word uint64) uint64 {
	return math.Float64bits(math.Round(math.Float64frombits(word)*e.scale) / e.scale)
}

func (e mantissaErase) apply(word uint64) uint64 {
	exponent := int(word>>52) & 0x7ff
	drop := min(52, e.quantum-(exponent-1023-52))
	if exponent == 0 || exponent == 0x7ff || drop <= 0 {
		return word
	}
	cleared := word & (^uint64(0) << drop)
	if cleared != word && e.restore(cleared) == word {
		return cleared
	}
	return word
}

// The experimental payload is [precision | optional erase bitmap and main size
// | tile control | main bytes | residual patches]. The benchmark supplies the
// fixed route and row count, as it does for the other experimental formats.
func (p *stageOneAblation) encode(f fixture) ([]byte, error) {
	p.control = append(p.control[:0], p.precision)
	p.main, p.patch = p.main[:0], p.patch[:0]
	words := f.words
	if p.mode.erase {
		erase := newMantissaErase(p.precision)
		p.control = append(p.control, make([]byte, (len(words)+7)/8)...)
		p.values = grow(p.values, len(words))
		for i, word := range words {
			p.values[i] = erase.apply(word)
			if p.values[i] != word {
				p.control[1+i/8] |= 1 << (i % 8)
			}
		}
		words = p.values
	}
	mainSizeOffset := len(p.control)
	if p.mode.patch {
		p.control = binary.LittleEndian.AppendUint32(p.control, 0)
	}
	for start := 0; start < len(words); start += ablationTileRows {
		tile := words[start:min(start+ablationTileRows, len(words))]
		if p.mode.delta {
			p.residuals = grow(p.residuals, len(tile))
			p.control = binary.LittleEndian.AppendUint64(p.control, tile[0])
			for i := range tile {
				p.residuals[i] = residual(floatColumn, deltaTwo, tile, i, 0, 0)
			}
			tile = p.residuals
		}
		width := 8
		if p.mode.patch {
			w, count := chooseWidth(tile, false)
			// Keep nibble packing outside this A/B. Both arms use byte planes.
			width = max(1, w)
			p.control = append(p.control, byte(width))
			p.control = binary.LittleEndian.AppendUint16(p.control, uint16(count))
			if count != 0 {
				limit := uint64(1) << (8 * width)
				for i, word := range tile {
					if word >= limit {
						p.patch = binary.LittleEndian.AppendUint16(p.patch, uint16(i))
						p.patch = binary.LittleEndian.AppendUint64(p.patch, word)
						tile[i] = 0
					}
				}
			}
		}
		if p.mode.planes {
			p.main = appendBytePlanes(p.main, tile, width)
		} else {
			for _, word := range tile {
				p.main = binary.LittleEndian.AppendUint64(p.main, word)
			}
		}
	}
	if p.mode.patch {
		binary.LittleEndian.PutUint32(p.control[mainSizeOffset:], uint32(len(p.main)))
	}
	p.block = append(p.block[:0], p.control...)
	p.block = append(p.block, p.main...)
	p.block = append(p.block, p.patch...)
	return p.block, nil
}

func (p *stageOneAblation) decode(b []byte, rows int) (column, error) {
	r := byteReader{b: b}
	precision := r.octet()
	if int(precision) >= len(decimalScales) || rows < 1 || rows > maxRows {
		return column{}, errBlock
	}
	var bitmap []byte
	if p.mode.erase {
		bitmap = r.take((rows + 7) / 8)
	}
	var mainSize int
	if p.mode.patch {
		size := r.take(4)
		if size == nil {
			return column{}, errBlock
		}
		mainSize = int(binary.LittleEndian.Uint32(size))
	}
	metaBytes := 0
	if p.mode.delta {
		metaBytes += 8
	}
	if p.mode.patch {
		metaBytes += 3
	}
	control := byteReader{b: r.take(metaBytes * ((rows + ablationTileRows - 1) / ablationTileRows))}
	main, patch := &r, &byteReader{}
	if p.mode.patch {
		main = &byteReader{b: r.take(mainSize)}
		patch = &r
	}
	p.output = (column{kind: floatColumn, words: p.output.words}).resize(rows)
	words := p.output.words
	for start := 0; start < rows; start += ablationTileRows {
		tile := words[start:min(start+ablationTileRows, rows)]
		var first uint64
		if p.mode.delta {
			first = control.word()
		}
		width, count := 8, 0
		if p.mode.patch {
			width = int(control.octet())
			n := control.take(2)
			if n == nil || (width != 1 && width != 2 && width != 4 && width != 8) {
				return column{}, errBlock
			}
			count = int(binary.LittleEndian.Uint16(n))
			if count > len(tile) || (width == 8 && count != 0) {
				return column{}, errBlock
			}
		}
		data := main.take(len(tile) * width)
		if data == nil {
			return column{}, errBlock
		}
		if p.mode.planes {
			clear(tile)
			for plane := 0; plane < width; plane++ {
				for i, x := range data[plane*len(tile) : (plane+1)*len(tile)] {
					tile[i] |= uint64(x) << (8 * plane)
				}
			}
		} else {
			for i := range tile {
				tile[i] = binary.LittleEndian.Uint64(data[i*8:])
			}
		}
		last := -1
		for i := 0; i < count; i++ {
			entry := patch.take(10)
			if entry == nil {
				return column{}, errBlock
			}
			row := int(binary.LittleEndian.Uint16(entry))
			if row <= last || row >= len(tile) {
				return column{}, errBlock
			}
			last = row
			tile[row] = binary.LittleEndian.Uint64(entry[2:])
		}
		if p.mode.delta {
			var delta uint64
			prev := ordered(first)
			tile[0] = first
			for i := 1; i < len(tile); i++ {
				delta += uint64(tsdb.ZigZagDecode(tile[i]))
				prev += delta
				tile[i] = unordered(prev)
			}
		}
	}
	if r.err != nil || control.err != nil || len(main.b) != 0 || len(patch.b) != 0 {
		return column{}, errBlock
	}
	if p.mode.erase {
		erase := newMantissaErase(precision)
		for i, word := range words {
			if bitmap[i/8]&(1<<(i%8)) != 0 {
				words[i] = erase.restore(word)
			}
		}
	}
	return p.output, nil
}
