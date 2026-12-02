package tsdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/mababaNiubi/variant"
)

func TestCreateTableRejectsFloatPrecisionAboveMaximum(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, prec := range []uint8{maxFloatPrecision + 1, 32, 255} {
		info := TableInfo{ColumnAttribute: ColumnAttribute{
			Name: fmt.Sprintf("bad%d", prec), Type: ColumnTypeFloat, FloatPrecision: prec,
		}}
		if err := db.CreateTable(info); !errors.Is(err, ErrorInvalidFloatPrecision) {
			t.Fatalf("CreateTable(float precision %d) error = %v, want ErrorInvalidFloatPrecision", prec, err)
		}
	}
	// A rejected table leaves nothing behind, and both ends of the range are
	// accepted.
	for _, prec := range []uint8{1, maxFloatPrecision} {
		info := TableInfo{ColumnAttribute: ColumnAttribute{
			Name: fmt.Sprintf("ok%d", prec), Type: ColumnTypeFloat, FloatPrecision: prec,
		}}
		if err := db.CreateTable(info); err != nil {
			t.Fatalf("CreateTable(float precision %d): %v", prec, err)
		}
	}
	if names := db.TableNames(); len(names) != 2 {
		t.Fatalf("tables after the test = %v, want only the two accepted ones", names)
	}
}

// A precision past the table used to panic on the second distinct value.
func TestFloatEncoderBoundsConfiguredPrecision(t *testing.T) {
	for _, prec := range []uint8{maxFloatPrecision + 1, 32, 255} {
		enc := NewFloatEncoder(prec)
		for _, v := range []float64{25.6, 26.6, 27.6} {
			if !enc.Write(variant.NewFloat64(v)) {
				t.Fatalf("precision %d: Write(%v) returned false", prec, v)
			}
		}
		if b, err := enc.Bytes(); err != nil || len(b) == 0 {
			t.Fatalf("precision %d: Bytes() = (%d bytes, %v)", prec, len(b), err)
		}
	}
}

// The auto-precision encoder raises its quantity to what a value needs, and
// decimalPlacesMath reports up to 20, one past the table.
func TestFloatEncoderAutoPrecisionStaysInsideTable(t *testing.T) {
	values := []float64{1e-13, 2.5, math.SmallestNonzeroFloat64, 1, -7.25}
	enc := NewFloatEncoder(0)
	for _, v := range values {
		if !enc.Write(variant.NewFloat64(v)) {
			t.Fatalf("Write(%v) returned false", v)
		}
	}
	b, err := enc.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	dec := &FloatDecoder{}
	dec.SetBytes(b)
	var got []float64
	for dec.Next() && len(got) < len(values) {
		f, _ := dec.Read().AsFloat64()
		got = append(got, f)
	}
	if len(got) != len(values) {
		t.Fatalf("decoded %d of %d values", len(got), len(values))
	}
	for i, want := range values {
		if !variant.IsFloat64Equal(got[i], want) {
			t.Errorf("value %d: got %v, want %v", i, got[i], want)
		}
	}
}

// A block whose header names a precision no encoder writes must fail to decode
// instead of panicking.
func TestFloatDecoderRejectsPrecisionAboveMaximum(t *testing.T) {
	enc := NewFloatEncoder(2)
	for _, v := range []float64{1.5, 2.5, 3.5} {
		enc.Write(variant.NewFloat64(v))
	}
	block, err := enc.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	// Byte 0 is the marker; the 5 precision bits start at byte 1. They are
	// produced with the encoder's own BitWriter, so the bit order matches.
	bw := NewBitWriter()
	if err := bw.WriteByte(0); err != nil {
		t.Fatal(err)
	}
	if err := bw.WriteBits(uint64(maxFloatPrecision+1), 5); err != nil {
		t.Fatal(err)
	}
	if err := bw.Flush(false); err != nil {
		t.Fatal(err)
	}
	block[1] = bw.Bytes()[1]

	dec := &FloatDecoder{}
	dec.SetBytes(block)
	if dec.Next() {
		t.Fatal("Next() = true for a block with an out-of-range precision")
	}
	if !errors.Is(dec.err, ErrorInvalidFileFormat) {
		t.Fatalf("decoder error = %v, want ErrorInvalidFileFormat", dec.err)
	}
}
