package qvp

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

func TestShortBatchWindowAndMerge(t *testing.T) {
	const first = math.MaxUint32 - 3
	for _, kind := range []columncodec.Kind{columncodec.Float64, columncodec.Int64, columncodec.Bool} {
		for _, w := range []int{1, 2} {
			for mode, shifts := range [][]int64{{12, 5, 19, 3}, {0, 0, 0, 0}, {0, 4, 8, 12}} {
				g := NewGroup(kind, columncodec.Options{})
				var ts [4][]int64
				var words [4][]uint64
				for i, d := range shifts {
					ts[i] = []int64{d, d + 2}[:w]
					words[i] = []uint64{uint64(0x7ff8000000001234 + i), uint64(1<<63) + uint64(i)}[:w]
					if kind == columncodec.Bool {
						words[i] = []uint64{uint64(i % 2), uint64(1 - i%2)}[:w]
					}
					if err := g.AddStoredWords(first+uint32(i), ts[i], words[i]); err != nil {
						t.Fatal(err)
					}
				}
				var raw []byte
				bound := g.RawLen()
				g.AppendTo(&raw)
				if !IsShort(raw) || int(raw[5]&^wholeWords) != mode || len(raw) > bound || g.Short() {
					t.Fatal(kind, w, mode, len(raw))
				}
				var s Scratch
				for i := range ts {
					id := uint32(first) + uint32(i)
					calls := 0
					err := DecodeRange(raw, id, kind, ts[i][0], math.MaxInt64, true, func(got uint32, x []int64, c columncodec.Column) {
						calls++
						if got != id || !slices.Equal(x, ts[i][w-1:]) || !slices.Equal(c.Words, words[i][w-1:]) {
							t.Fatal(got, x, c)
						}
					}, &s)
					if err != nil || calls != 1 {
						t.Fatal(calls, err)
					}
					if err = DecodeRange(raw, id, kind, 0, ts[i][0]-1, false, func(uint32, []int64, columncodec.Column) { t.Fatal("window miss") }, &s); err != nil {
						t.Fatal(err)
					}
				}
				n := 0
				err := new(MergeScratch).DecodeMergeColumns(raw, kind, 1, true, 2, func(id uint32, x []int64, c columncodec.Column, b []byte, ticks bool) {
					if ticks || b != nil || id != first+uint32(n) || !slices.Equal(x, ts[n]) || !slices.Equal(c.Words, words[n]) {
						t.Fatal(id, x, c)
					}
					n++
				})
				if err != nil || n != 4 {
					t.Fatal(n, err)
				}
			}
		}
	}
}

func TestShortBatchRejectCorrupt(t *testing.T) {
	g := NewGroup(columncodec.Bool, columncodec.Options{})
	for i := int64(0); i < 3; i++ {
		if err := g.AddStoredWords(uint32(i), []int64{i, i + 1}, []uint64{0, 1}); err != nil {
			t.Fatal(err)
		}
	}
	var raw []byte
	g.AppendTo(&raw)
	check := func(b []byte) {
		t.Helper()
		visit := func(uint32, []int64, columncodec.Column) {}
		for _, err := range []error{DecodeColumns(b, false, 0, columncodec.Bool, visit, new(Scratch)), new(MergeScratch).DecodeColumns(b, columncodec.Bool, visit)} {
			if !errors.Is(err, disk.ErrCorrupt) {
				t.Fatalf("accepted %x: %v", b, err)
			}
		}
	}
	for i := range raw {
		check(raw[:i])
	}
	check(append(bytes.Clone(raw), 0))
	for _, idx := range []int{2, 3, 4, 5, 6, 7, len(raw) - 1} {
		b := bytes.Clone(raw)
		b[idx] = 255
		check(b)
	}
	b := bytes.Clone(raw)
	binary.LittleEndian.PutUint32(b[8:], math.MaxUint32)
	check(b)
	b = bytes.Clone(raw)
	binary.LittleEndian.PutUint64(b[12:], math.MaxUint64)
	check(b)
	b = bytes.Clone(raw)
	b[21] = b[20]
	check(b)
}

func TestShortBatchMixedFallback(t *testing.T) {
	for _, id := range []uint32{2, 9} {
		g := NewGroup(columncodec.Int64, columncodec.Options{})
		for i := range 2 {
			if err := g.AddStoredWords(uint32(i), []int64{1}, []uint64{uint64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		n := 1
		if id == 2 {
			n = 2
		}
		if err := g.AddStoredWords(id, []int64{1, 2}[:n], []uint64{uint64(id), 10}[:n]); err != nil {
			t.Fatal(err)
		}
		var raw []byte
		g.AppendTo(&raw)
		if IsShort(raw) {
			t.Fatal("expected ordinary group")
		}
		count := 0
		err := DecodeColumns(raw, false, 0, columncodec.Int64, func(sid uint32, ts []int64, c columncodec.Column) {
			if c.Words[0] != uint64(sid) {
				t.Fatal(sid, c)
			}
			count += len(ts)
		}, new(Scratch))
		if err != nil || count != 2+n {
			t.Fatal(count, err)
		}
	}
}

func TestShortBatchWordOrders(t *testing.T) {
	// Both encodings must preserve arbitrary bits, including different NaN payloads.
	for _, whole := range []bool{false, true} {
		g := NewGroup(columncodec.Float64, columncodec.Options{})
		var expected []uint64
		for j := 0; j < 128; j++ {
			w := math.Float64bits(float64(j))
			if whole {
				w = uint64(0x7ff8000000000000) | uint64(uint32(j)*0x9e3779b1)
			}
			expected = append(expected, w)
			if err := g.AddStoredWords(uint32(j), []int64{int64(j * j)}, []uint64{w}); err != nil {
				t.Fatal(err)
			}
		}
		var data []byte
		g.AppendTo(&data)
		if (data[5]&wholeWords != 0) != whole {
			t.Fatalf("orientation %x", data[5])
		}
		if !ShortMatches(data, 0, 127, 128) || ShortMatches(data, 0, 128, 128) || ShortMatches(data, 1, 128, 128) || ShortMatches(data, 0, 127, 127) {
			t.Fatal("directory mismatch")
		}
		var got []uint64
		if err := DecodeColumns(data, false, 0, columncodec.Float64, func(_ uint32, _ []int64, c columncodec.Column) { got = append(got, c.Words...) }, new(Scratch)); err != nil || !slices.Equal(expected, got) {
			t.Fatal(err, got)
		}
	}
}

func TestShortBatchInvalidOptions(t *testing.T) {
	g := NewGroup(columncodec.Float64, columncodec.Options{TileRows: -1})
	if err := g.AddStoredWords(0, []int64{1}, []uint64{0}); !errors.Is(err, columncodec.ErrColumn) || g.Rows() != 0 {
		t.Fatal(err)
	}
}
