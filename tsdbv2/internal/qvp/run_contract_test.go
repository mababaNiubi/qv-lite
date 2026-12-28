package qvp

import (
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

func TestRunContract(t *testing.T) {
	g := NewGroup(columncodec.Float64, columncodec.Options{})
	if err := g.AddWords(1, []int64{1}, nil); err == nil || g.Rows() != 0 {
		t.Fatal("accepted mismatched lengths")
	}
}

func TestRunTimeOrder(t *testing.T) {
	g := NewGroup(columncodec.Float64, columncodec.Options{})
	data, err := columncodec.Encode(columncodec.Column{Kind: columncodec.Float64, Words: []uint64{0, 1}}, columncodec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.AddRawValues(1, []int64{10, 9}, data); err == nil {
		t.Fatal("accepted unordered raw run")
	}
	g.finishRun(1, []int64{10, 9}, data) // bypass writer to exercise both readers
	var raw []byte
	g.AppendTo(&raw)
	visit := func(uint32, []int64, columncodec.Column) { t.Error("visited unordered run") }
	for _, err := range []error{DecodeColumns(raw, false, 0, columncodec.Float64, visit, new(Scratch)), new(MergeScratch).DecodeColumns(raw, columncodec.Float64, visit)} {
		if !errors.Is(err, disk.ErrCorrupt) {
			t.Errorf("order: %v", err)
		}
	}
}

func TestRunRepairMerge(t *testing.T) {
	const n = 513
	ts := make([]int64, n)
	words := make([]uint64, n)
	for i := range words {
		ts[i] = int64(i)
		words[i] = math.Float64bits(float64(i)/100) + uint64(i%3)
	}
	g := NewGroup(columncodec.Float64, columncodec.Options{Strategy: columncodec.RepairFrameTicks})
	if err := g.AddWords(1, ts, words); err != nil {
		t.Fatal(err)
	}
	if err := g.AddWords(2, ts[:1], []uint64{1 << 63}); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	g.AppendTo(&raw)
	var dec MergeScratch
	for _, limit := range []int{0, 256} {
		count := 0
		err := dec.DecodeMergeColumns(raw, columncodec.Float64, limit, false, 0, func(id uint32, times []int64, col columncodec.Column, data []byte, ticks bool) {
			count++
			if ticks || (len(data) > 0) != (limit > 0 && id == 1) {
				t.Fatal("unexpected merge path")
			}
			if len(data) > 0 {
				var err error
				col.Words, err = dec.DecodeRawWords(data, col.Kind, len(times))
				if err != nil {
					t.Fatal(err)
				}
			}
			if id == 1 && (!slices.Equal(times, ts) || !slices.Equal(col.Words, words)) || id == 2 && !slices.Equal(col.Words, []uint64{1 << 63}) {
				t.Fatal("merge mismatch")
			}
		})
		if err != nil || count != 2 {
			t.Fatalf("merge: %v, %d", err, count)
		}
	}
}

func TestAdjacentRunOrder(t *testing.T) {
	for _, ts := range [][]int64{{1, 2}, {10, 11}, {12, 12}} {
		g := NewGroup(columncodec.Float64, columncodec.Options{})
		if err := g.AddWords(1, []int64{9, 10}, []uint64{0, 1}); err != nil {
			t.Fatal(err)
		}
		if err := g.AddWords(1, ts, []uint64{0, 1}); err == nil {
			t.Fatal("accepted overlap")
		}
		data, err := columncodec.Encode(columncodec.Column{Kind: columncodec.Float64, Words: []uint64{0, 1}}, columncodec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		g.finishRun(1, ts, append(g.vals, data...))
		var raw []byte
		g.AppendTo(&raw)
		visit := func(uint32, []int64, columncodec.Column) {}
		for _, err := range []error{DecodeRange(raw, 1, columncodec.Float64, 10, 10, true, visit, new(Scratch)), new(MergeScratch).DecodeColumns(raw, columncodec.Float64, visit)} {
			if !errors.Is(err, disk.ErrCorrupt) {
				t.Errorf("%v: %v", ts, err)
			}
		}
	}
}
