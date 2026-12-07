package main

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

const xorReferenceLowMask = uint64(1)<<48 - 1

type xorReferenceMode byte

const (
	xorPreviousLow xorReferenceMode = iota
	xorFirstSameHigh
	xorLastSameHigh
)

type xorReferenceEntry struct {
	word uint64
	used bool
}

type xorReferenceState struct {
	previous uint64
	entries  [64]xorReferenceEntry
}

// The unmodified plain high bytes identify the reference on both sides.
// An exact tag check prevents a small-table collision from using a wrong
// reference, and table size is independent of input values and length.
func (s *xorReferenceState) transform(word uint64, mode xorReferenceMode, decoding bool) uint64 {
	if mode == xorPreviousLow {
		result := word ^ (s.previous & xorReferenceLowMask)
		s.previous = word
		if decoding {
			s.previous = result
		}
		return result
	}
	high := word >> 48
	entry := &s.entries[(high^(high>>6)^(high>>12))&63]
	if !entry.used || entry.word>>48 != high {
		entry.word, entry.used = word, true
		return word
	}
	result := word ^ (entry.word & xorReferenceLowMask)
	if mode == xorLastSameHigh {
		entry.word = word
		if decoding {
			entry.word = result
		}
	}
	return result
}

func fieldXORReferenceCodec(name string, mode xorReferenceMode) floatProbeCodec {
	var out []byte
	var decoded = column{kind: floatColumn}
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		out = slices.Grow(out[:0], 8*len(f.words))
		for first := 0; first < len(f.words); first += fieldLayoutTileRows {
			var state xorReferenceState
			for _, word := range f.words[first:min(first+fieldLayoutTileRows, len(f.words))] {
				out = binary.LittleEndian.AppendUint64(out, state.transform(word, mode, false))
			}
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows || len(b) != 8*rows {
			return column{}, errBlock
		}
		decoded = decoded.resize(rows)
		for first := 0; first < rows; first += fieldLayoutTileRows {
			var state xorReferenceState
			for i := first; i < min(first+fieldLayoutTileRows, rows); i++ {
				word := binary.LittleEndian.Uint64(b[8*i:])
				decoded.words[i] = state.transform(word, mode, true)
			}
		}
		return decoded, nil
	}}
}

func TestFieldXORReferences(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI, ETT and NAB CSV directory")
	}
	const rows = 4096
	work := readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", rows,
		[]fieldWindow{{"held-window", 8192}}, []string{"T6"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", rows,
		[]fieldWindow{{"held-window", 16384}}, []string{"HUFL"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ambient_temperature_system_failure.csv"), "nab-ambient", 3072,
		[]fieldWindow{{"independent", 1024}}, []string{"value"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			diskDir := t.TempDir()
			for _, codec := range []floatProbeCodec{
				newFieldFloatLayout("raw-rows", xorRows, false),
				newFieldFloatLayout("xor-previous-full", xorRows, true),
				fieldXORReferenceCodec("xor-previous-low", xorPreviousLow),
				fieldXORReferenceCodec("xor-first-same-high", xorFirstSameHigh),
				fieldXORReferenceCodec("xor-last-same-high", xorLastSameHigh),
			} {
				logFieldXORAnchors(t, w, codec)
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(diskDir, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
			for _, choice := range []floatProbeCodec{
				fieldXORChoiceCodec("xor-match-bytes", appendFieldXORMatches),
				fieldXORChoiceCodec("xor-repeat-only", appendFieldXORRepeats),
			} {
				choice = layeredWithNulls(choice, floatColumn)
				measureZstdCooperation(t, choice, w, stamps, filepath.Join(diskDir, choice.name+".tsb"))
				logFieldDecodeCost(t, w, choice)
			}
		})
	}
}

// Count five-byte row-start repetitions within each logical block. This is a
// reference diagnostic, not a model of the compressor's hash table or window.
func logFieldXORAnchors(t *testing.T, w workload, codec floatProbeCodec) {
	t.Helper()
	const fiveBytes = uint64(1)<<40 - 1
	var repeated, zero, rows int
	for _, f := range w.blocks {
		body, err := codec.encode(f)
		if err != nil || len(body) != f.rows()*8 {
			t.Fatalf("%s did not produce fixed-width rows: %v", codec.name, err)
		}
		seen := make(map[uint64]struct{}, f.rows())
		for i := 0; i < len(body); i += 8 {
			anchor := binary.LittleEndian.Uint64(body[i:]) & fiveBytes
			if _, found := seen[anchor]; found {
				repeated++
			}
			seen[anchor] = struct{}{}
			if anchor == 0 {
				zero++
			}
			rows++
		}
	}
	t.Logf("XOR_ANCHORS %s %s repeated_prefixes=%d zero_prefixes=%d rows=%d", w.name, codec.name, repeated, zero, rows)
}

func TestFieldXORReferenceRoundTrip(t *testing.T) {
	words := make([]uint64, fieldLayoutTileRows+3)
	values := [...]uint64{0, 1<<63 | 17, 0x3ff0000000000042, 0x7ff8000000000042, 0xbff0000000000042, 19}
	for i := range words {
		words[i] = values[i%len(values)]
	}
	f := fixture{column: column{kind: floatColumn, words: words}}
	for mode := xorPreviousLow; mode <= xorLastSameHigh; mode++ {
		codec := fieldXORReferenceCodec("reference", mode)
		body, err := codec.encode(f)
		if err != nil || len(body) != len(words)*8 {
			t.Fatalf("reference %d did not produce one exact-width output per row: %v", mode, err)
		}
		got, err := codec.decode(body, len(words))
		if err != nil || !slices.Equal(words, got.words) {
			t.Fatalf("reference %d changed the raw words: %v", mode, err)
		}
		if _, err := codec.decode(body[:len(body)-1], len(words)); err == nil {
			t.Fatalf("reference %d accepted a truncated word", mode)
		}
	}
}
