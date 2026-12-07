package main

import (
	"encoding/binary"
	"math"
	"math/bits"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

func TestFloatFrontTailProbe(t *testing.T) {
	if os.Getenv("QV_FLOAT_FRONT_TAIL_PROBE") != "1" {
		t.Skip("set QV_FLOAT_FRONT_TAIL_PROBE=1 to run the front/tail probe")
	}
	precisions := map[string]uint8{
		"app_temperature_clean": 1, "app_temperature_noisy": 1,
		"app_stock_price_float": 2, "app_grid_frequency_noisy": 3,
		"app_grid_voltage_rms": 1, "app_grid_current_rms": 2, "app_grid_active_power": 0,
		"app_grid_voltage_waveform": 1, "app_grid_current_waveform": 3,
		"app_sine_clean": 0, "app_sine_noisy": 0, "app_trend_noisy": 3,
		"app_hvac_mode_id": 0, "app_hvac_mode_bounce": 0,
	}
	const rows, blocks, seed = 16384, 3, 42
	work := applicationWorkloads(rows, blocks, seed, func(name string) bool {
		_, ok := precisions[name]
		return ok
	})
	work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
	work = append(work, frontTailRegimeWorkload(rows, blocks, seed))
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			precision := precisions[w.name]
			if w.blocks[0].kind == integerColumn {
				logFrontTailProfile(t, w, 0)
				return
			}
			var xdmi tsdb.Encoder = &tsdb.ZFloatEncoder{}
			if precision > 0 {
				xdmi = tsdb.NewFloatEncoder(precision, rows)
			}
			// Three decimal places is a trial scale for full-precision samples.
			// Whole-watt active power is known to have scale one.
			if precision == 0 && w.name != "app_grid_active_power" {
				precision = 3
			}
			logFrontTailProfile(t, w, precision)
			codecs := []floatProbeCodec{
				floatAblationXDMI(xdmi, "current"),
				newXORPlaneCodec("previous-erase-bit-planes", xorSparseBitPlanes, true, precision, 4096),
				newFloatFrontTailCodec("xor-window-rows", precision, 4096, frontTailUncut, false),
				newFloatFrontTailCodec("split-tail-rows", precision, 4096, frontTailNearest, false),
				newFloatFrontTailCodec("split-tail-byte-planes", precision, 4096, frontTailNearest, true),
				newFloatFrontTailCodec("split-tail-byte-planes-512", precision, 512, frontTailNearest, true),
				newFloatFrontTailCodec("xdmi-tail-rows", precision, 4096, frontTailXDMI, false),
				newFloatFrontTailCodec("xdmi-tail-byte-planes", precision, 4096, frontTailXDMI, true),
				newFloatFrontTailCodec("xdmi-tail-byte-planes-512", precision, 512, frontTailXDMI, true),
			}
			// Reuse the earlier quantized baseline when the source precision is known.
			if precisions[w.name] > 0 {
				codecs = append(codecs, floatProbeCodecs(t, rows, precision)[1:3]...)
			}
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			for _, codec := range codecs {
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
				switch codec.name {
				case "split-tail-rows", "split-tail-byte-planes", "xdmi-tail-rows", "xdmi-tail-byte-planes":
					logFrontTailRoute(t, codec, w, 4096)
				case "split-tail-byte-planes-512", "xdmi-tail-byte-planes-512":
					logFrontTailRoute(t, codec, w, 512)
				}
			}
		})
	}
}

func frontTailRegimeWorkload(rows, blocks int, seed uint64) workload {
	w := workload{name: "changing_regimes"}
	noise := rand.New(rand.NewPCG(seed, 611))
	for block := 0; block < blocks; block++ {
		c := (column{kind: floatColumn}).resize(rows)
		for i := range c.words {
			row := block*rows + i
			v := 16.010 + 0.06*math.Sin(float64(row)/53)
			switch {
			case row%4096 < 1024:
				c.words[i] = decimalReading(16.010, 1000)
			case row%4096 < 2560:
				c.words[i] = decimalReading(v, 1000)
			default:
				c.words[i] = math.Float64bits(v + 0.008*noise.NormFloat64())
			}
		}
		w.blocks = append(w.blocks, prepare(c))
	}
	return w
}

func logFrontTailRoute(t *testing.T, codec floatProbeCodec, w workload, tileRows int) {
	t.Helper()
	tiles, cutTiles, exceptions := 0, 0, 0
	for _, f := range w.blocks {
		encoded, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		for row := 0; row < f.rows(); row += tileRows {
			m := encoded[5+frontTailMetaSize*(row/tileRows):]
			tiles++
			if m[8] != 0 {
				cutTiles++
			}
			exceptions += int(binary.LittleEndian.Uint16(m[10:]))
		}
	}
	t.Logf("FRONT_TAIL_ROUTE %s %s %d %d %d", w.name, codec.name, tiles, cutTiles, exceptions)
}

func logFrontTailProfile(t *testing.T, w workload, precision uint8) {
	t.Helper()
	var pairs, equal, exponentChange, signChange, lead16, trail8, rowCount, recoverable, predictedBits int
	var xdmiRecoverable, xdmiPredictedBits int
	erase := newMantissaErase(precision)
	for _, block := range w.blocks {
		for i := 1; i < len(block.words); i++ {
			prev, word := block.words[i-1], block.words[i]
			x := prev ^ word
			pairs++
			if x == 0 {
				equal++
				continue
			}
			if x&0x7ff0000000000000 != 0 {
				exponentChange++
			}
			if x>>63 != 0 {
				signChange++
			}
			if bits.LeadingZeros64(x) >= 16 {
				lead16++
			}
			if bits.TrailingZeros64(x) >= 8 {
				trail8++
			}
		}
		if block.kind != floatColumn {
			continue
		}
		for start := 0; start < len(block.words); start += 4096 {
			tile := block.words[start:min(start+4096, len(block.words))]
			rowCount += len(tile)
			for _, rule := range []frontTailRule{frontTailNearest, frontTailXDMI} {
				cut := rule.cut(tile, precision, erase)
				if cut == 0 {
					continue
				}
				count := 0
				for _, word := range tile {
					if rule.restore(word&(^uint64(0)<<cut), erase) == word {
						count++
					}
				}
				if rule == frontTailXDMI {
					xdmiRecoverable += count
					xdmiPredictedBits += cut * len(tile)
				} else {
					recoverable += count
					predictedBits += cut * len(tile)
				}
			}
		}
	}
	t.Logf("FRONT_TAIL_PROFILE %s %d %d %d %d %d %d %d %d %d %d %d %d", w.name, pairs, equal,
		exponentChange, signChange, lead16, trail8, precision, rowCount, recoverable, predictedBits,
		xdmiRecoverable, xdmiPredictedBits)
}

// A shared cut keeps the zero-filled region at the same bit position for the
// entire tile. The largest exponent determines the least aggressive safe cut.
func sharedMantissaCut(tile []uint64, quantum int) int {
	maxExponent := 1
	for _, word := range tile {
		maxExponent = max(maxExponent, int(word>>52)&0x7ff)
	}
	return max(0, min(52, quantum-(maxExponent-1023-52)))
}

const frontTailMetaSize = 12 // initial high word, cut, width, exception count

type frontTailRule byte

const (
	frontTailUncut frontTailRule = iota
	frontTailNearest
	frontTailXDMI
)

func (rule frontTailRule) cut(words []uint64, precision uint8, erase mantissaErase) int {
	if rule == frontTailNearest {
		return sharedMantissaCut(words, erase.quantum)
	}
	if rule == frontTailUncut || precision == 0 {
		return 0
	}
	// The experiment only probes precisions 0..6. The entries match the
	// production XDMI precision table. Out-of-range words are tested by the
	// same bitwise restoration check and can use the exact tail stream.
	retainedByPrecision := [...]int{0, 4, 7, 10, 14, 17, 20}
	cut, found := 52, false
	for _, word := range words {
		exponent := int(word>>52&0x7ff) - 1023
		retained := retainedByPrecision[precision] + exponent
		if retained > 0 && retained < 52 {
			cut = min(cut, 52-retained)
			found = true
		}
	}
	if !found {
		return 0
	}
	return cut
}

func (rule frontTailRule) restore(word uint64, erase mantissaErase) uint64 {
	if rule != frontTailXDMI {
		return erase.restore(word)
	}
	// Match FloatDecoder.roundBits: the cleared mantissa moves the value
	// toward zero, so recovery rounds away from zero.
	v := math.Float64frombits(word)
	product := v * erase.scale
	if v == 0 || math.IsInf(product, 0) {
		return word
	}
	if v < 0 {
		return math.Float64bits(math.Floor(product+1e-9) / erase.scale)
	}
	return math.Float64bits(math.Ceil(product-1e-9) / erase.scale)
}

// Payload: [scale | main length | tile control] [front XOR body] [original tails].
// The predictor only sees the high words. Exact exceptional tails never feed it.
func newFloatFrontTailCodec(name string, precision uint8, tileRows int, rule frontTailRule, planes bool) floatProbeCodec {
	var out, main, tail []byte
	var residuals []uint64
	var decoded column
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		out = grow(out, 5+frontTailMetaSize*((f.rows()+tileRows-1)/tileRows))
		out[0] = precision
		main, tail = main[:0], tail[:0]
		erase := newMantissaErase(precision)
		for start := 0; start < f.rows(); start += tileRows {
			words := f.words[start:min(f.rows(), start+tileRows)]
			cut := rule.cut(words, precision, erase)
			if cut != 0 {
				mask := ^uint64(0) << cut
				stride := max(1, len(words)/32)
				misses, checked := 0, 0
				for i := 0; i < len(words); i += stride {
					checked++
					if rule.restore(words[i]&mask, erase) != words[i] {
						misses++
					}
				}
				if misses*8 > checked {
					cut = 0
				}
			}
			mask := ^uint64(0) << cut
			seed := words[0] & mask
			previous := seed
			var restored uint64
			if cut != 0 {
				restored = rule.restore(seed, erase)
			}
			residuals = grow(residuals, len(words))
			var active uint64
			exceptions := 0
			for i, word := range words {
				high := word & mask
				x := (previous ^ high) >> cut
				residuals[i] = x
				active |= x
				previous = high
				if cut != 0 {
					if x != 0 {
						restored = rule.restore(high, erase)
					}
					if restored != word {
						tail = binary.LittleEndian.AppendUint16(tail, uint16(i))
						tail = appendFrontTailWord(tail, word&^mask, (cut+7)/8)
						exceptions++
					}
				}
			}
			width := (bits.Len64(active) + 7) / 8
			meta := out[5+frontTailMetaSize*(start/tileRows):]
			binary.LittleEndian.PutUint64(meta, seed)
			meta[8], meta[9] = byte(cut), byte(width)
			binary.LittleEndian.PutUint16(meta[10:], uint16(exceptions))
			if width > 0 {
				if planes && width > 1 {
					main = appendBytePlanes(main, residuals, width)
				} else {
					for _, x := range residuals {
						main = appendFrontTailWord(main, x, width)
					}
				}
			}
		}
		binary.LittleEndian.PutUint32(out[1:], uint32(len(main)))
		out = append(out, main...)
		return append(out, tail...), nil
	}, decode: func(b []byte, rows int) (column, error) {
		if len(b) < 5 || rows < 1 || rows > maxRows || int(b[0]) >= len(decimalScales) {
			return column{}, errBlock
		}
		erase := newMantissaErase(b[0])
		r := byteReader{b: b[5:]}
		meta := r.take(frontTailMetaSize * ((rows + tileRows - 1) / tileRows))
		main := byteReader{b: r.take(int(binary.LittleEndian.Uint32(b[1:])))}
		if r.err != nil {
			return column{}, errBlock
		}
		decoded.kind = floatColumn
		decoded = decoded.resize(rows)
		for start := 0; start < rows; start += tileRows {
			m := meta[frontTailMetaSize*(start/tileRows):]
			previous, cut, width := binary.LittleEndian.Uint64(m), int(m[8]), int(m[9])
			n := min(tileRows, rows-start)
			exceptions := int(binary.LittleEndian.Uint16(m[10:]))
			if cut > 52 || width > (64-cut+7)/8 || exceptions > n || (cut == 0 && exceptions != 0) {
				return column{}, errBlock
			}
			tile := decoded.words[start : start+n]
			clear(tile)
			data := main.take(n * width)
			if main.err != nil {
				return column{}, errBlock
			}
			if width > 0 {
				if planes && width > 1 {
					for offset := 0; offset < width; offset++ {
						for i, value := range data[offset*n : (offset+1)*n] {
							tile[i] |= uint64(value) << (8 * offset)
						}
					}
				} else {
					for i := range tile {
						tile[i] = readFrontTailWord(data[i*width : (i+1)*width])
					}
				}
			}
			patchWidth := (cut + 7) / 8
			patch := byteReader{b: r.take(exceptions * (2 + patchWidth))}
			nextRow := n
			var restored uint64
			if cut != 0 {
				restored = rule.restore(previous, erase)
			}
			for i, x := range tile {
				previous ^= x << cut
				tile[i] = previous
				if cut == 0 {
					continue
				}
				if x != 0 {
					restored = rule.restore(previous, erase)
				}
				if nextRow == n && len(patch.b) > 0 {
					nextRow = int(binary.LittleEndian.Uint16(patch.take(2)))
					if nextRow < i || nextRow >= n {
						return column{}, errBlock
					}
				}
				if nextRow == i {
					tile[i] |= readFrontTailWord(patch.take(patchWidth))
					nextRow = n
				} else {
					tile[i] = restored
				}
			}
			if r.err != nil || patch.err != nil || len(patch.b) != 0 || nextRow != n {
				return column{}, errBlock
			}
		}
		if len(main.b) != 0 || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

func appendFrontTailWord(dst []byte, value uint64, width int) []byte {
	for i := 0; i < width; i++ {
		dst = append(dst, byte(value>>(8*i)))
	}
	return dst
}

func readFrontTailWord(data []byte) uint64 {
	var value uint64
	for i, x := range data {
		value |= uint64(x) << (8 * i)
	}
	return value
}

func TestFloatFrontTailExactRoundTrip(t *testing.T) {
	base := math.Float64bits(16.001)
	f := fixture{column: column{kind: floatColumn, words: make([]uint64, 4097)}}
	for i := range f.words {
		f.words[i] = base
		if i%71 == 23 {
			f.words[i]++ // An exact low-bit correction, with regular rows after it.
		}
	}
	f.words[300] = math.Float64bits(15.999)
	f.words[301] = math.Float64bits(-16.001)
	f.words[4096] = 0x7ff8000000000042
	for _, route := range []struct {
		rule   frontTailRule
		planes bool
	}{{frontTailNearest, false}, {frontTailNearest, true}, {frontTailXDMI, false}, {frontTailXDMI, true}} {
		p := newFloatFrontTailCodec("test", 3, 4096, route.rule, route.planes)
		b, err := p.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		if b[13] == 0 || binary.LittleEndian.Uint16(b[15:]) == 0 {
			t.Fatal("fixture did not exercise a split tail with exceptions")
		}
		got, err := p.decode(b, f.rows())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compare(f.column, got, false); err != nil {
			t.Fatal(err)
		}
		if _, err := p.decode(b[:len(b)-1], f.rows()); err == nil {
			t.Fatal("truncated tail accepted")
		}
	}
}

func TestXDMIFrontTailConfiguredPrecision(t *testing.T) {
	const precision = 3
	input := []float64{15.99971, 16.00149, 16.00149, -16.00149, -15.99971,
		131072.10019, -131072.10019, math.Copysign(0, -1), 0.0}
	enc := tsdb.NewFloatEncoder(precision, len(input))
	for _, v := range input {
		enc.Write(variant.NewFloat64(v))
	}
	b, err := enc.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	var dec tsdb.FloatDecoder
	dec.SetBytes(b)
	current, err := readFloatProbe(&dec, len(input), func(v variant.Variant) float64 {
		x, _ := v.AsFloat64()
		return x
	})
	if err != nil {
		t.Fatal(err)
	}
	// Check the existing encoder's configured-precision target independently.
	for i, v := range input {
		if v != 0 {
			v = math.Ceil(v*1000-1e-9) / 1000
		}
		if current.words[i] != math.Float64bits(v) {
			t.Fatalf("configured XDMI result at %d differs from the current input rounding rule", i)
		}
	}
	codec := newFloatFrontTailCodec("test", precision, 512, frontTailXDMI, true)
	data, err := codec.encode(fixture{column: current})
	if err != nil {
		t.Fatal(err)
	}
	if data[13] == 0 {
		t.Fatal("fixture did not exercise the XDMI tail cut")
	}
	got, err := codec.decode(data, len(input))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := compare(current, got, false); err != nil {
		t.Fatal(err)
	}
}
