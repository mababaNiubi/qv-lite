package main

import (
	"encoding/binary"
	"math"
	"math/bits"
	"testing"
)

// Both modes write exactly one control byte per XOR and the same little-endian
// significant bytes. The layout alone determines what Zstd can match.
func newXORWidthProbe(separate bool) floatProbeCodec {
	const mixedWidth, separatedWidth = byte(0), byte(1)
	mode, name := mixedWidth, "xor-width-inline"
	if separate {
		mode, name = separatedWidth, "xor-width-separate"
	}
	var out []byte
	var decoded column
	return floatProbeCodec{
		name: name,
		encode: func(f fixture) ([]byte, error) {
			if f.rows() == 0 {
				return nil, errBlock
			}
			previous := f.words[0]
			out = binary.LittleEndian.AppendUint64(append(out[:0], mode), previous)
			controlStart := len(out)
			if separate {
				out = append(out, make([]byte, f.rows()-1)...)
			}
			for i, word := range f.words[1:] {
				x := previous ^ word
				width := (bits.Len64(x) + 7) / 8
				if separate {
					out[controlStart+i] = byte(width)
				} else {
					out = append(out, byte(width))
				}
				out = appendFrontTailWord(out, x, width)
				previous = word
			}
			return out, nil
		},
		decode: func(payload []byte, rows int) (column, error) {
			if rows < 1 || rows > maxRows || len(payload) < 9 ||
				(payload[0] != mixedWidth && payload[0] != separatedWidth) {
				return column{}, errBlock
			}
			r := byteReader{b: payload[9:]}
			var controls []byte
			if payload[0] == separatedWidth {
				controls = r.take(rows - 1)
				if r.err != nil {
					return column{}, errBlock
				}
			}
			decoded.kind = floatColumn
			decoded = decoded.resize(rows)
			previous := binary.LittleEndian.Uint64(payload[1:9])
			decoded.words[0] = previous
			for i := 1; i < rows; i++ {
				var width byte
				if controls != nil {
					width = controls[i-1]
				} else {
					width = r.octet()
				}
				if r.err != nil || width > 8 {
					return column{}, errBlock
				}
				data := r.take(int(width))
				if r.err != nil || (width != 0 && data[width-1] == 0) {
					return column{}, errBlock
				}
				previous ^= readFrontTailWord(data)
				decoded.words[i] = previous
			}
			if len(r.b) != 0 {
				return column{}, errBlock
			}
			return decoded, nil
		},
	}
}

func TestXORWidthLayouts(t *testing.T) {
	f := fixture{column: column{kind: floatColumn, words: []uint64{
		0, 0, math.Float64bits(1), 1 << 63, 0x7ff8ab1234123456, 0x7ff8ab12341234af,
	}}}
	sizes := [2]int{}
	for i := range sizes {
		codec := newXORWidthProbe(i == 1)
		payload, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		sizes[i] = len(payload)
		got, err := codec.decode(payload, f.rows())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compare(f.column, got, false); err != nil {
			t.Fatal(err)
		}
		if _, err := codec.decode(payload[:len(payload)-1], f.rows()); err == nil {
			t.Fatal("accepted a truncated XOR")
		}
	}
	if sizes[0] != sizes[1] {
		t.Fatalf("layout changed the stage-one byte count: %v", sizes)
	}
}

func TestSelectedFieldCodecVerifiesUnsampledValues(t *testing.T) {
	const rows = 128
	f := fixture{column: (column{kind: floatColumn}).resize(rows)}
	for i := range f.words {
		f.words[i] = math.Float64bits(float64(i) / 10)
	}
	codec := selectedFieldCodec(rows)
	for mode := byte(0); mode <= 1; mode++ {
		if mode == 1 {
			// Row 3 is between the sampled rows, so only full validation can
			// discover the extra bit.
			f.words[3] = math.Float64bits(math.Nextafter(0.3, 1))
		}
		payload, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		if payload[0] != mode {
			t.Fatalf("selected mode %d, want %d", payload[0], mode)
		}
		got, err := codec.decode(payload, rows)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compare(f.column, got, false); err != nil {
			t.Fatal(err)
		}
	}
}
