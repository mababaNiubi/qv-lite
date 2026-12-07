package main

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func TestFieldFloatPartialDictionary(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to ETT, UCI and NAB inputs")
	}
	const rows = 4096
	work := readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", rows,
		[]fieldWindow{{"held-window", 16384}}, []string{"HUFL"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", rows,
		[]fieldWindow{{"independent", 8192}}, []string{"RH_1"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ambient_temperature_system_failure.csv"), "nab-ambient", 3072,
		[]fieldWindow{{"control", 1024}}, []string{"value"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			candidate := fieldPartialFloatDictionary()
			raw := newFieldFloatLayout("raw-rows", xorRows, false)
			var picked int
			for _, f := range w.blocks {
				body, err := candidate.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				switch body[0] {
				case 2:
					picked++
				case 0:
					plain, err := raw.encode(f)
					if err != nil || !bytes.Equal(body[1:], plain) {
						t.Fatalf("rejected dictionary changed raw bytes: %v", err)
					}
				default:
					t.Fatalf("expected a high-diversity control, got layout %d", body[0])
				}
			}
			t.Logf("PARTIAL_DICTIONARY_SELECTION %s partial_blocks=%d/%d", w.name, picked, len(w.blocks))
			if picked == 0 {
				return
			}
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			opts := columncodec.Options{Strategy: columncodec.Binary32Rows, Decimal: true, Places: 3, TileRows: 512}
			if strings.HasPrefix(w.name, "appliances") {
				opts.Strategy = columncodec.TickRepairs
			}
			disk := t.TempDir()
			for _, codec := range []floatProbeCodec{
				raw,
				reviewColumnCodec("columncodec-reference", floatColumn, opts),
				candidate,
			} {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(disk, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

type floatWordFrequency struct {
	word  uint64
	count int
}

// Zero is a literal escape. Store only repeated words and use the same ID
// for every occurrence. Literal escapes keep their original bytes and order.
func fieldPartialFloatDictionary() floatProbeCodec {
	full := fieldFloatDictionary("partial-float-dictionary", false)
	counts := make(map[uint64]int)
	var hot []floatWordFrequency
	var out []byte
	encodeFull := full.encode
	full.encode = func(f fixture) ([]byte, error) {
		rows := len(f.words)
		if rows < 8 || rows > 4096 {
			return encodeFull(f)
		}
		clear(counts)
		for _, word := range f.words {
			counts[word]++
		}
		if len(counts) <= fieldFloatDictionaryLimit {
			return encodeFull(f)
		}
		// Even admitting every repeated word can only save eight bytes for
		// each occurrence after the first. Pay for the ID stream first.
		if 8*(rows-len(counts)) <= rows {
			out = appendLiteralFloatRows(out[:0], f.words)
			return out, nil
		}
		hot = hot[:0]
		for word, count := range counts {
			if count > 1 {
				hot = append(hot, floatWordFrequency{word: word, count: count})
			}
		}
		slices.SortFunc(hot, func(a, b floatWordFrequency) int {
			if byCount := cmp.Compare(b.count, a.count); byCount != 0 {
				return byCount
			}
			return cmp.Compare(a.word, b.word)
		})
		selected := hot[:min(len(hot), fieldFloatDictionaryLimit-1)]
		var covered int
		for _, entry := range selected {
			covered += entry.count
		}
		out = binary.AppendUvarint(append(out[:0], 2), uint64(len(selected)))
		bytesNeeded := len(out) + rows + 8*(len(selected)+rows-covered)
		if bytesNeeded >= 1+8*rows {
			out = appendLiteralFloatRows(out[:0], f.words)
			return out, nil
		}
		clear(counts)
		out = slices.Grow(out, bytesNeeded-len(out))
		start := len(out)
		out = out[:start+rows]
		for i, entry := range selected {
			counts[entry.word] = i + 1
			out = binary.LittleEndian.AppendUint64(out, entry.word)
		}
		for i, word := range f.words {
			id := byte(counts[word])
			out[start+i] = id
			if id == 0 {
				out = binary.LittleEndian.AppendUint64(out, word)
			}
		}
		return out, nil
	}
	return full
}

func TestFieldFloatPartialDictionaryRoundTrip(t *testing.T) {
	words := make([]uint64, 2048)
	for i := range words {
		words[i] = uint64(i % 390)
	}
	words[len(words)-1] = 0x7ff8000000000042
	codec := fieldPartialFloatDictionary()
	f := fixture{column: column{kind: floatColumn, words: words}}
	body, err := codec.encode(f)
	if err != nil || body[0] != 2 {
		t.Fatalf("expected a partial dictionary: %v", err)
	}
	got, err := codec.decode(body, len(words))
	if err != nil || !slices.Equal(got.words, words) {
		t.Fatalf("literal escape did not restore the original bits: %v", err)
	}
	if _, err := codec.decode(body[:len(body)-1], len(words)); err == nil {
		t.Fatal("accepted a truncated literal escape")
	}
}
