package columncodec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestQVCFormatExamples(t *testing.T) {
	file, err := os.ReadFile("../../docs/reference/FORMAT.md")
	if err != nil {
		t.Fatal(err)
	}
	doc := strings.ReplaceAll(string(file), "\r\n", "\n")
	floatColumn := func(values ...float64) Column {
		c := Column{Kind: Float64}
		for _, v := range values {
			c.Words = append(c.Words, math.Float64bits(v))
		}
		return c
	}
	// First six consecutive rows of grid-frequency.check.bin, first segment.
	grid := floatColumn(50.013, 49.997, 49.977, 49.964, 49.957, 49.952)
	counter := Column{Kind: Int64, Words: []uint64{100}}
	for i := range 32 {
		counter.Words = append(counter.Words, counter.Words[i]+[...]uint64{1, 0, 2, 3}[i%4])
	}
	repaired := Column{Kind: Float64}
	for q := 200; q < 216; q++ {
		repaired.Words = append(repaired.Words, math.Float64bits(float64(q)/10))
	}
	repaired.Words[3] = math.Float64bits(math.Nextafter(20.3, math.Inf(1)))
	temperature := Column{Kind: Float64}
	for i := range 64 {
		v := 20.0
		if i >= 32 && i < 48 {
			v = 20.1
		}
		temperature.Words = append(temperature.Words, math.Float64bits(v))
	}
	cases := []struct {
		name string
		col  Column
		opt  Options
	}{
		{"grid", grid, Options{Decimal: true, Places: 3}},
		{"frame-steps", floatColumn(1, 1.01, 1.01, 1.02), Options{Strategy: FrameTicks, Decimal: true, Places: 2}},
		{"missing", Column{Kind: Bool, Words: []uint64{1, 0, 0, 1, 0, 0, 0, 0, 0, 1}, Valid: []byte{0x0d, 0x03}}, Options{TileRows: 4}},
		{"counter", counter, Options{}},
		{"strings", Column{Kind: String, Text: []string{"冷", "冷", "冷", "冷", "热", "热", "热", "热", "冷", "冷", "冷", "冷"}}, Options{}},
		{"xor", Column{Kind: Float64, Words: []uint64{0x3ff0000000000000, 0x3ff0000000000001, 0x3ff0000000000003, 0x3ff0000000000002}}, Options{}},
		{"repairs", repaired, Options{Strategy: TickRepairs, Decimal: true, Places: 1}},
		{"temperature", temperature, Options{Decimal: true, Places: 1}},
		{"tail", floatColumn(20.1, 20.2, 20.3, math.Nextafter(20.4, math.Inf(1)), 20.3, 20.2, 20.1, 20.0), Options{Decimal: true, Places: 1}},
		{"special", Column{Kind: Float64, Words: []uint64{1 << 63, 0, 0x7ff8000000000042}}, Options{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The bytes printed for the reader are the wire-format fixture.
			_, block, found := strings.Cut(doc, "<!-- qvc:"+tc.name+" -->\n```text\n")
			hexText, _, closed := strings.Cut(block, "\n```")
			if !found || !closed {
				t.Fatal("missing hex example in FORMAT.md")
			}
			want, err := hex.DecodeString(strings.Join(strings.Fields(hexText), ""))
			if err != nil {
				t.Fatal(err)
			}
			raw, err := Encode(tc.col, tc.opt)
			if err != nil {
				t.Fatal(err)
			}
			direct, err := Encode(tc.col, Options{Strategy: Raw, TileRows: tc.opt.TileRows})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("QVC %d bytes (direct QVC %d bytes): % x", len(raw), len(direct), raw)
			if !bytes.Equal(raw, want) {
				t.Fatalf("encoder differs from FORMAT.md\n got % x\n doc % x", raw, want)
			}
			got, err := DecodeRows(want, tc.col.Rows())
			if err != nil || got.Kind != tc.col.Kind || !bytes.Equal(got.Valid, tc.col.Valid) ||
				!slices.Equal(got.Words, tc.col.Words) || !slices.Equal(got.Text, tc.col.Text) {
				t.Fatalf("decode changed values or validity: %+v, %v", got, err)
			}
		})
	}
}

func TestDecodeRowsChecksMetadata(t *testing.T) {
	empty := []byte{'Q', 'V', 'C', 1, byte(Bool), 0, 0, 0x80, 4}
	if got, err := DecodeRows(empty, 0); err != nil || got.Kind != Bool || got.Rows() != 0 {
		t.Fatal("empty QVC", err)
	}
	for _, rows := range []int{-1, 1, MaxRows + 1} {
		if _, err := DecodeRows(empty, rows); !errors.Is(err, ErrFormat) {
			t.Fatalf("accepted %d rows for empty QVC", rows)
		}
	}
	if _, err := DecodeRows([]byte("arbitrary payload"), 0); !errors.Is(err, ErrFormat) {
		t.Fatal("expected a QVC header")
	}
}
