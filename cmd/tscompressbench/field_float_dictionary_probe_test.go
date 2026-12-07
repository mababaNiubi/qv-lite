package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

const fieldFloatDictionaryLimit = 256 // Every original row gets exactly one byte.

func TestFieldFloatDictionary(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to ETT, NDBC and NAB inputs")
	}
	const rows = 4096
	work := readFieldFloatWork(t, filepath.Join(dir, "ETTm1.csv"), "ett1", rows,
		[]fieldWindow{{"reference", 16384}}, []string{"LULL"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", rows,
		[]fieldWindow{{"held-window", 16384}}, []string{"HUFL"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", rows,
		[]fieldWindow{{"held-window", 60000}}, []string{"LULL"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "41001h2023.csv"), "ndbc41001", rows,
		[]fieldWindow{{"independent", 32768}}, []string{"sea_surface_temperature", "wind_spd"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ambient_temperature_system_failure.csv"), "nab-ambient", 3072,
		[]fieldWindow{{"control", 1024}}, []string{"value"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			rawTable := fieldFloatDictionary("raw-float-dictionary", false)
			xorTable := fieldFloatDictionary("xor-float-dictionary", true)
			count, total := checkFloatDictionaryRuns(t, w, rawTable, xorTable)
			t.Logf("FLOAT_DICTIONARY_SELECTION %s dictionary_runs=%d/%d", w.name, count, total)
			if count == 0 {
				return // Rejected runs produce the verified raw stream, plus their mode byte.
			}
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			disk := t.TempDir()
			opts := columncodec.Options{Strategy: columncodec.Binary32Rows, Decimal: true, Places: 3, TileRows: 512}
			if strings.HasPrefix(w.name, "ndbc") {
				opts.Strategy, opts.Places = columncodec.Binary32Decimal, 1
			}
			for _, codec := range []floatProbeCodec{
				newFieldFloatLayout("raw-rows", xorRows, false),
				reviewColumnCodec("columncodec-reference", floatColumn, opts),
				rawTable, xorTable,
			} {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(disk, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

func checkFloatDictionaryRuns(t *testing.T, w workload, raw, xor floatProbeCodec) (used, total int) {
	t.Helper()
	literal := newFieldFloatLayout("raw-rows", xorRows, false)
	for _, f := range w.blocks {
		for first := 0; first < f.rows(); {
			if !f.isValid(first) {
				first++
				continue
			}
			end := first + 1
			for end < f.rows() && f.isValid(end) {
				end++
			}
			run := layeredSlice(f, first, end)
			plain, err := raw.encode(run)
			if err != nil || len(plain) == 0 {
				t.Fatalf("raw dictionary encoding: %v", err)
			}
			coded, err := xor.encode(run)
			if err != nil || len(coded) == 0 || coded[0] != plain[0] {
				t.Fatalf("the table XOR changed admission: %v", err)
			}
			total++
			if coded[0] == 0 {
				original, err := literal.encode(run)
				if err != nil || !bytes.Equal(original, coded[1:]) || !bytes.Equal(plain, coded) {
					t.Fatalf("dictionary fallback changed the raw bytes: %v", err)
				}
			} else {
				p, x := byteReader{b: plain[1:]}, byteReader{b: coded[1:]}
				if p.uvarint() != x.uvarint() || !bytes.Equal(p.take(run.rows()), x.take(run.rows())) {
					t.Fatal("table XOR changed the sequence of row IDs")
				}
				used++
			}
			first = end
		}
	}
	return used, total
}

// IDs represent complete IEEE-754 values. XOR never changes the byte that
// Zstd sees for a recurring value within this logical block.
func fieldFloatDictionary(name string, xorTable bool) floatProbeCodec {
	index := make(map[uint64]byte, fieldFloatDictionaryLimit)
	var words [fieldFloatDictionaryLimit]uint64
	var ids, out []byte
	decoded := column{kind: floatColumn}
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		clear(index)
		ids = grow(ids, len(f.words))
		var previous uint64
		var id byte
		for i, word := range f.words {
			if i == 0 || word != previous {
				var found bool
				id, found = index[word]
				if !found {
					if len(index) == len(words) {
						return appendLiteralFloatRows(out[:0], f.words), nil
					}
					id = byte(len(index))
					index[word], words[id] = id, word
				}
			}
			ids[i], previous = id, word
		}
		count := len(index)
		out = binary.AppendUvarint(append(out[:0], 1), uint64(count))
		if count == 0 || len(out)+len(ids)+8*count >= 1+8*len(f.words) {
			return appendLiteralFloatRows(out[:0], f.words), nil
		}
		slices.Sort(words[:count])
		var sortedIDs [fieldFloatDictionaryLimit]byte
		for i, word := range words[:count] {
			sortedIDs[index[word]] = byte(i)
		}
		for _, id := range ids {
			out = append(out, sortedIDs[id])
		}
		if xorTable {
			out = appendXORWindows(out, words[:count], false)
		} else {
			for _, word := range words[:count] {
				out = binary.LittleEndian.AppendUint64(out, word)
			}
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows {
			return column{}, errBlock
		}
		decoded = decoded.resize(rows)
		r := byteReader{b: b}
		mode := r.octet()
		switch mode {
		case 0:
			for i := range decoded.words {
				decoded.words[i] = r.word()
			}
		case 1, 2:
			count := r.uvarint()
			if r.err != nil || count == 0 || count > fieldFloatDictionaryLimit || count > uint64(rows) {
				return column{}, errBlock
			}
			if mode == 2 && count == fieldFloatDictionaryLimit {
				return column{}, errBlock
			}
			rowIDs := r.take(rows)
			var table [fieldFloatDictionaryLimit]uint64
			if mode == 1 && xorTable {
				readXORWindows(&r, table[:count])
			} else {
				for i := range table[:count] {
					table[i] = r.word()
				}
			}
			for i, id := range rowIDs {
				if mode == 2 {
					if id == 0 {
						decoded.words[i] = r.word()
						continue
					}
					id--
				}
				if uint64(id) >= count {
					return column{}, errBlock
				}
				decoded.words[i] = table[id]
			}
		default:
			return column{}, errBlock
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

func appendLiteralFloatRows(dst []byte, words []uint64) []byte {
	dst = slices.Grow(dst, 1+len(words)*8)
	dst = append(dst, 0)
	for _, word := range words {
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst
}

func TestFieldFloatDictionaryRoundTrip(t *testing.T) {
	values := [...]uint64{0x3ff030ff00a00000, 1 << 63, 0, 0x7ff8000000000042, 0xfff0000000000000}
	words := make([]uint64, 513)
	for i := range words {
		words[i] = values[i%len(values)]
	}
	for _, useXOR := range []bool{false, true} {
		codec := fieldFloatDictionary("dictionary", useXOR)
		body, err := codec.encode(fixture{column: column{kind: floatColumn, words: words}})
		if err != nil || body[0] != 1 {
			t.Fatalf("dictionary did not encode repeated values: %v", err)
		}
		got, err := codec.decode(body, len(words))
		if err != nil || !slices.Equal(got.words, words) {
			t.Fatalf("dictionary changed input bits: %v", err)
		}
		if _, err := codec.decode(body[:len(body)-1], len(words)); err == nil {
			t.Fatal("accepted a truncated dictionary")
		}
		body[2] = byte(len(values)) // first ID after a one-byte mode and count
		if _, err := codec.decode(body, len(words)); err == nil {
			t.Fatal("accepted an ID beyond the dictionary")
		}
	}
}
