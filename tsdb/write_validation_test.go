package tsdb

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/mababaNiubi/variant"
)

// A value the table's encoder cannot represent must be rejected at write time.
// Otherwise the WAL record is accepted, the encoder records a sticky error at
// segment-encode time, and every later flush (and write) of the table fails.
func TestWriteRejectsUnencodableValues(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "f", Type: ColumnTypeFloat, FloatPrecision: 4}}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "i", Type: ColumnTypeInt}}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_000_000_000_000)

	cases := []struct {
		name  string
		table string
		value variant.Variant
		want  error
	}{
		{"float NaN", "f", variant.NewFloat64(math.NaN()), ErrorUnsupportedNaN},
		{"float +Inf", "f", variant.NewFloat64(math.Inf(1)), ErrorUnsupportedInf},
		{"float -Inf", "f", variant.NewFloat64(math.Inf(-1)), ErrorUnsupportedInf},
		{"float string NaN", "f", variant.NewString("NaN"), ErrorUnsupportedNaN},
		{"int non-numeric string", "i", variant.NewString("nope"), ErrorValueTypeMismatch},
	}
	for _, tc := range cases {
		ok, err := db.Write(tc.table, "t", base, tc.value)
		if ok || !errors.Is(err, tc.want) {
			t.Fatalf("%s: Write = (%v, %v), want (false, %v)", tc.name, ok, err, tc.want)
		}
	}

	// A batch validates every point before accepting any of them.
	if n, err := db.WriteBatch("f", []TagPoint{
		{Tag: "t", Timestamp: base, Value: variant.NewFloat64(1)},
		{Tag: "t", Timestamp: base + 1, Value: variant.NewFloat64(math.NaN())},
	}); n != 0 || !errors.Is(err, ErrorUnsupportedNaN) {
		t.Fatalf("WriteBatch with NaN = (%d, %v), want (0, %v)", n, err, ErrorUnsupportedNaN)
	}

	// Nested NaN in an adaptive table is rejected too.
	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "a", Type: ColumnTypeUnknown}}); err != nil {
		t.Fatal(err)
	}
	nested := variant.NewValueMap(map[string]variant.Variant{"v": variant.NewFloat64(math.NaN())})
	if ok, err := db.Write("a", "t", base, nested); ok || !errors.Is(err, ErrorUnsupportedNaN) {
		t.Fatalf("adaptive nested NaN: Write = (%v, %v), want (false, %v)", ok, err, ErrorUnsupportedNaN)
	}

	// A map key longer than the block format's one-byte name length fails the
	// adaptive encoder at flush time; reject it at write time instead.
	longKey := variant.NewValueMap(map[string]variant.Variant{
		strings.Repeat("k", maxColumnNameLen+1): variant.NewInt64(1),
	})
	if ok, err := db.Write("a", "t", base, longKey); ok || !errors.Is(err, ErrorColumnNameTooLong) {
		t.Fatalf("adaptive long map key: Write = (%v, %v), want (false, %v)", ok, err, ErrorColumnNameTooLong)
	}
	// A fixed-structure schema with an over-long column name is rejected when
	// the table is created.
	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{
		Name: "badstruct",
		Type: ColumnTypeStructure,
		Structure: []ColumnAttribute{
			{Name: strings.Repeat("c", maxColumnNameLen+1), Type: ColumnTypeInt},
		},
	}}); !errors.Is(err, ErrorColumnNameTooLong) {
		t.Fatalf("CreateTable with a long column name = %v, want %v", err, ErrorColumnNameTooLong)
	}
	// A normal map still round-trips.
	if ok, err := db.Write("a", "t", base+1, variant.NewValueMap(map[string]variant.Variant{"v": variant.NewInt64(7)})); !ok || err != nil {
		t.Fatalf("normal map write = (%v, %v), want accepted", ok, err)
	}

	// Values the encoders do accept still go through: numeric strings and
	// floats into an integer table, bools into a float table.
	for _, tc := range []struct {
		table string
		value variant.Variant
	}{
		{"i", variant.NewString("42")},
		{"i", variant.NewFloat64(7.0)},
		{"f", variant.NewBool(true)},
		{"f", variant.NewInt64(3)},
	} {
		if ok, err := db.Write(tc.table, "ok", base, tc.value); !ok || err != nil {
			t.Fatalf("%s/%v: Write = (%v, %v), want accepted", tc.table, tc.value, ok, err)
		}
	}
	if _, err := db.QueryAll("i", "ok", base-1, base+1, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after rejected writes: %v", err)
	}
}
