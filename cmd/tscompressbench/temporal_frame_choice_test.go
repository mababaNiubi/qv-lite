package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

// Reorder only the exception bytes of the delta probe. Both controls keep the
// headers, widths, low bytes, seeds and float repairs. BlockFile packs each
// result normally. The experiment supplies the chosen layout to the reader.
func temporalPairedPositions(base floatProbeCodec, fixed bool) floatProbeCodec {
	name := "gap_then_high"
	if fixed {
		name = "row16_then_high"
	}
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		b, err := base.encode(f)
		if err != nil {
			return nil, err
		}
		return rewriteTemporalPositions(b, f.rows(), fixed, true)
	}, decode: func(b []byte, rows int) (column, error) {
		original, err := rewriteTemporalPositions(b, rows, fixed, false)
		if err != nil {
			return column{}, err
		}
		return base.decode(original, rows)
	}}
}

func rewriteTemporalPositions(b []byte, rows int, fixed, toPairs bool) ([]byte, error) {
	if rows < 1 || rows > maxRows || len(b) < 3 || temporalMode(b[0]) != temporalDelta {
		return nil, errBlock
	}
	r := byteReader{b: b[3:]}
	out := append(make([]byte, 0, len(b)), b[:3]...)
	var positions [temporalRows]int
	var highs [temporalRows]uint64
	for start := 0; start < rows; start += temporalRows {
		n := min(temporalRows, rows-start)
		header := r.b
		switch r.octet() {
		case 0:
			r.take(8 * n)
			if r.err != nil {
				return nil, r.err
			}
			out = append(out, header[:len(header)-len(r.b)]...)
			continue
		case 1:
		default:
			return nil, errBlock
		}
		repairs := r.uvarint()
		r.uvarint() // Group seed, copied verbatim below.
		w, count := int(r.octet()), r.uvarint()
		if repairs > uint64(n) || w > 8 || count > uint64(n-1) || w == 8 && count > 0 {
			return nil, errBlock
		}
		r.take((n - 1) * w)
		if r.err != nil {
			return nil, r.err
		}
		out = append(out, header[:len(header)-len(r.b)]...)
		pos, high := positions[:count], highs[:count]
		previous := -1
		for j := range pos {
			if !toPairs && fixed {
				word := r.take(2)
				if word == nil {
					return nil, errBlock
				}
				pos[j] = int(binary.LittleEndian.Uint16(word))
			} else {
				gap := r.uvarint()
				if gap < 1 || gap > uint64(n-2-previous) {
					return nil, errBlock
				}
				pos[j] = previous + int(gap)
			}
			if pos[j] <= previous || pos[j] >= n-1 {
				return nil, errBlock
			}
			previous = pos[j]
			if !toPairs {
				high[j] = r.uvarint()
			}
		}
		if toPairs {
			for j := range high {
				high[j] = r.uvarint()
			}
		}
		previous = -1
		for j, at := range pos {
			if high[j] == 0 || bits.Len64(high[j]) > 64-8*w {
				return nil, errBlock
			}
			if toPairs && fixed {
				out = binary.LittleEndian.AppendUint16(out, uint16(at))
			} else {
				out = binary.AppendUvarint(out, uint64(at-previous))
			}
			if toPairs {
				out = binary.AppendUvarint(out, high[j])
			}
			previous = at
		}
		if !toPairs {
			for _, v := range high {
				out = binary.AppendUvarint(out, v)
			}
		}
		tail := r.b
		for range repairs {
			r.uvarint()
			r.uvarint()
		}
		if r.err != nil {
			return nil, r.err
		}
		out = append(out, tail[:len(tail)-len(r.b)]...)
	}
	if len(r.b) != 0 {
		return nil, errBlock
	}
	return out, nil
}

// One explicit byte per physical frame. The file still carries the usual
// BlockFile prefix, CRC and index. No search or timing heuristic in this size test.
type temporalSmallerFrame struct{}

func (temporalSmallerFrame) Encode(raw []byte) []byte {
	z := (tsdb.ZstdCompressor{}).Encode(raw)
	if len(z) < len(raw) {
		return append([]byte{1}, z...)
	}
	return append([]byte{0}, raw...)
}

func (temporalSmallerFrame) Decode(data []byte) ([]byte, error) {
	if len(data) > 0 {
		switch data[0] {
		case 0:
			return bytes.Clone(data[1:]), nil
		case 1:
			return (tsdb.ZstdCompressor{}).Decode(data[1:])
		}
	}
	return nil, errBlock
}

func TestTemporalFrameDecision(t *testing.T) {
	dir := os.Getenv("QV_TEMPORAL_INPUT")
	if dir == "" {
		t.Skip("export the public data windows with feature_review/temporal.py")
	}
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var sources []temporalSource
	if err := json.Unmarshal(manifest, &sources); err != nil {
		t.Fatal(err)
	}
	// Known examples used to explain a mechanism, not to fit a selector.
	wanted := map[string]bool{"active-power-winter": true, "active-power-2009july": true, "minute-voltage-summer": true,
		"tide-8518750": true, "plaid-193-V": true, "trade-quantity": true, "trade-price": true}
	var table bytes.Buffer
	table.WriteString("window\tlayout\trows\tvalue_bytes\tframe_input\traw_file\tzstd_file\tmixed_file\tframes\traw_frames_in_mixed\tsequences\tmatched_bytes\tliteral_bytes\trle_bytes\thuffman_input\thuffman_stored\n")
	for _, src := range sources {
		if !wanted[src.Name] {
			continue
		}
		delete(wanted, src.Name)
		t.Run(src.Name, func(t *testing.T) {
			if src.Kind != "float" {
				t.Fatal("unexpected schema for frame control")
			}
			w := readTemporalWork(t, dir, src, "check", floatColumn)
			stamps, step, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			base := temporalCodec("gaps_together_highs_together", floatColumn, src.Places, temporalDelta)
			codecs := []floatProbeCodec{temporalPairedPositions(base, true), temporalPairedPositions(base, false), base}
			if src.Name == "tide-8518750" {
				previous := layeredTickOptions{mode: layeredD2, decimals: src.Places, tileRows: temporalRows, planes: true, correct: true, splitHigh: true}
				codecs = append(codecs, newLayeredTickCodec("prior_second_delta", previous), temporalCodec("new_second_delta", floatColumn, src.Places, temporalSlope))
			}
			for _, codec := range codecs {
				folder := t.TempDir()
				captured := new(zstdCapturedFrames)
				z := checkFramedProbe(t, codec, w, stamps, step, filepath.Join(folder, "z.tsb"), captured)
				raw := checkFramedProbeWithReader(t, codec, w, stamps, step, filepath.Join(folder, "raw.tsb"), tsdb.NoCompressor{}, tsdb.NoCompressor{})
				mixed := checkFramedProbeWithReader(t, codec, w, stamps, step, filepath.Join(folder, "mixed.tsb"), temporalSmallerFrame{}, temporalSmallerFrame{})
				input, literals, rle, sequences, rawFrames, saved := 0, 0, 0, 0, 0, 0
				var huffman zstdHuffmanBytes
				for i, frame := range captured.frames {
					zframe := captured.compressed[i]
					s, l, r, err := inspectZstdFrameDetails(zframe, &huffman)
					if err != nil || l+r > len(frame) {
						t.Fatalf("invalid frame counters: %v", err)
					}
					sequences, literals, rle = sequences+s, literals+l, rle+r
					input += len(frame)
					if len(zframe) < len(frame) {
						saved += len(frame) - len(zframe)
					} else {
						rawFrames++
					}
				}
				if want := raw + int64(len(captured.frames)-saved); mixed != want {
					t.Fatalf("expected %d bytes including mode tags, got %d", want, mixed)
				}
				values, rows := 0, 0
				for _, block := range w.blocks {
					b, err := codec.encode(block)
					if err != nil {
						t.Fatal(err)
					}
					values, rows = values+len(b), rows+block.rows()
				}
				fmt.Fprintf(&table, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n", src.Name, codec.name, rows, values, input, raw, z, mixed, len(captured.frames), rawFrames, sequences, input-literals-rle, literals, rle, huffman.input, huffman.stored)
			}
		})
	}
	if len(wanted) != 0 {
		t.Fatalf("input is missing required control windows: %v", wanted)
	}
	if path := os.Getenv("QV_TEMPORAL_FRAME_RESULT"); path != "" && !t.Failed() {
		if err := os.WriteFile(path, table.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
}
