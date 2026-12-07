package main

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestTwoStageRoundTrip(t *testing.T) {
	workloads := synthetic(4097, 2, 42, func(string) bool { return true })
	for _, stage := range []stageTwo{plain, zstdFrame, lz4Block} {
		t.Run(stage.String(), func(t *testing.T) {
			e, err := newTwoStage(1024, false, stage, zstd.SpeedDefault)
			if err != nil {
				t.Fatal(err)
			}
			defer e.close()
			e.byteIDs = stage == zstdFrame
			e.entropyGate = stage == zstdFrame
			e.timeScale = stage == zstdFrame
			e.decimalTiles = stage == zstdFrame
			for _, w := range workloads {
				for _, f := range w.blocks {
					want := f.column
					want.words = slices.Clone(want.words)
					data, err := e.encode(f.column)
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(want.words, f.words) {
						t.Fatalf("%s: encode mutated its input", w.name)
					}
					if e.entropyGate && w.name == "int_noise" && (stageOne(data[8]) != numericRaw || stageTwo(data[9]) != plain) {
						t.Fatal("expected high-entropy inputs to bypass both compression stages")
					}
					if e.timeScale && w.name == "ts_quantized" && stageOne(data[8]) != timestampScaled {
						t.Fatal("expected quantized timestamps to use decimal scaling")
					}
					if e.decimalTiles && w.name == "float_decimal_outlier" && stageOne(data[8]) != floatMixedTiles {
						t.Fatal("expected a float outlier to allow decimals in the other tiles")
					}
					got, err := e.decode(data)
					if err != nil {
						t.Fatalf("%s: %v", w.name, err)
					}
					if _, err := compare(want, got, false); err != nil {
						t.Fatalf("%s: %v", w.name, err)
					}
				}
			}
		})
	}
}

func TestTwoStageSpecialValues(t *testing.T) {
	e, err := newTwoStage(5, false, plain, zstd.SpeedDefault)
	if err != nil {
		t.Fatal(err)
	}
	defer e.close()
	cases := []column{
		{kind: floatColumn, words: []uint64{0, 1 << 63, 0x7ff8000000001234, 0xfff8000000004321,
			math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1)), 1, 1<<63 | 1, math.Float64bits(131072.1)}},
		{kind: integerColumn, words: []uint64{1 << 63, math.MaxInt64, math.MaxUint64, 0, 10, 50, 5}},
		{kind: integerColumn, words: []uint64{5, 12}, valid: []byte{0}},
		{kind: stringColumn, text: []string{"", "测量🙂", "测温", "\x00\xff", "", "text"}, valid: []byte{0x3b}},
		{kind: boolColumn, words: []uint64{1}},
	}
	for _, want := range cases {
		encoded, err := e.encode(want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := e.decode(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compare(want, got, false); err != nil {
			t.Fatal(err)
		}
		if _, err := e.decode(encoded[:len(encoded)-1]); err == nil {
			t.Fatal("decoded truncated block")
		}
	}
}

func TestResidualStreams(t *testing.T) {
	e := &twoStage{}
	words := []uint64{0, 255, 256, 65535, 65536, 1<<32 - 1, 1 << 32, math.MaxUint64, 2}
	e.writeVByte(words)
	c, m, p := byteReader{b: e.control}, byteReader{b: e.main}, byteReader{}
	out := make([]uint64, len(words))
	if !readResiduals(out, streamVByte, &c, &m, &p) || !slices.Equal(words, out) || c.err != nil || m.err != nil {
		t.Fatalf("StreamVByte decoded %v", out)
	}
	words = make([]uint64, 201)
	for i := range words {
		words[i] = 10000 + uint64(i+i%3)
	}
	words[77] = 1 << 63
	e.control, e.main = nil, nil
	e.encodeTile(integerColumn, words)
	if len(e.patch) == 0 {
		t.Fatal("expected an exceptional residual in the patch stream")
	}
	c, m, p = byteReader{b: e.control}, byteReader{b: e.main}, byteReader{b: e.patch}
	out = make([]uint64, len(words))
	if !decodeTile(out, false, &c, &m, &p) || !slices.Equal(words, out) {
		t.Fatal("patched residuals did not round trip")
	}
}

func TestCSVFixture(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.csv")
	if err := os.WriteFile(path, []byte("\\N\n131072.1\n-0\n5.008\n"), 0600); err != nil {
		t.Fatal(err)
	}
	w, err := readCSV(path, "float", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(w.blocks) != 2 || !bytes.Equal(w.blocks[0].valid, []byte{6}) ||
		w.blocks[0].words[2] != 1<<63 || w.blocks[1].rows() != 1 {
		t.Fatal("CSV did not preserve NULL, signed zero or the partial block")
	}
}
