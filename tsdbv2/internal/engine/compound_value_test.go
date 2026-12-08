package engine

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

func packTableValue(schema *tableSchema, v variant.Variant, dst []byte) ([]byte, error) {
	var enc compoundEncoder
	return enc.pack(schema, v, dst)
}

func TestDynamicPackedValueExact(t *testing.T) {
	s := schemaFor(UnknownKind, 1, nil)
	values := []variant.Variant{variant.NewUInt64(math.MaxUint64), variant.NewInt64(math.MinInt64), variant.NewFloat64(math.Copysign(0, -1)), variant.NewString(""), variant.NewBool(false)}
	for _, v := range values {
		p, err := packTableValue(s, v, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, err := unpackTableValue(s, string(p))
		if err != nil || out.Type() != v.Type() {
			t.Fatalf("type %d roundtrip %v, %v", v.Type(), out.Type(), err)
		}
		again, err := packTableValue(s, out, nil)
		if err != nil || string(p) != string(again) {
			t.Fatalf("lost scalar bits %x -> %x, %v", p, again, err)
		}
	}
	for _, v := range []variant.Variant{variant.NewEmpty(), variant.NewValueMap(nil), variant.NewValueList(nil), variant.NewFloat64(math.NaN()), variant.NewFloat64(math.Inf(1))} {
		if _, err := packTableValue(s, v, nil); !errors.Is(err, ErrValueType) {
			t.Fatalf("invalid type %d returned %v", v.Type(), err)
		}
	}
}

func TestStructurePackedStatesAndSchema(t *testing.T) {
	fields := []Field{{Name: "a", Kind: StringKind}, {Name: "b", Kind: UnknownKind}, {Name: "c", Kind: StructureKind, Fields: []Field{{Name: "u", Kind: UnknownKind}, {Name: "missing", Kind: BoolKind}}}, {Name: "empty", Kind: StructureKind}}
	s := schemaFor(StructureKind, 1, fields)
	obj := variant.NewValueMap(map[string]variant.Variant{"b": variant.NewEmpty(), "c": variant.NewValueMap(map[string]variant.Variant{"u": variant.NewUInt64(math.MaxUint64)}), "empty": variant.NewValueMap(nil)})
	data, err := packTableValue(s, obj, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := unpackTableValue(s, string(data))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got.MapGet("a"); ok {
		t.Fatal("missing field became present")
	}
	b, ok := got.MapGet("b")
	if !ok || b.Type() != variant.TypeEmpty {
		t.Fatal("explicit null lost")
	}
	empty, ok := got.MapGet("empty")
	if !ok || empty.Type() != variant.TypeMap || empty.Len() != 0 {
		t.Fatal("empty object lost")
	}
	c, _ := got.MapGet("c")
	u, ok := c.MapGet("u")
	n, err := u.AsUInt64()
	if !ok || u.Type() != variant.TypeUInt64 || n != math.MaxUint64 || err != nil {
		t.Fatalf("nested UInt64: %v / %d, %v", u.Type(), n, err)
	}
	earlier := schemaFor(StructureKind, 1, fields[:2])
	if _, err := readTableCell(earlier, string(data), false); !errors.Is(err, errCorrupt) {
		t.Fatalf("future ID accepted by old schema: %v", err)
	}
	bad := variant.NewValueMap(map[string]variant.Variant{"c": variant.NewValueMap(map[string]variant.Variant{"new": variant.NewBool(true)})})
	if _, err := packTableValue(s, bad, nil); !errors.Is(err, ErrUnknownField) {
		t.Fatalf("undeclared nested key: %v", err)
	}
}

func TestStructureSizeBeforeAdmission(t *testing.T) {
	db, err := openSharedTable(t.TempDir(), Options{}, 1, qvp.Structure, &Database{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.closeFiles()
	s := schemaFor(StructureKind, 1, []Field{{Name: "a", Kind: StringKind}, {Name: "b", Kind: StringKind}})
	db.shared.schema.Store(s)
	large := strings.Repeat("x", MaxTextBytes)
	obj := func(b string) variant.Variant {
		return variant.NewValueMap(map[string]variant.Variant{"a": variant.NewString(large), "b": variant.NewString(b)})
	}
	// Both length prefixes use three bytes. The structure tag and both
	// field IDs, length prefixes and scalar tags consume 11 bytes.
	exact := obj(large[:MaxTextBytes-11])
	p, err := packTableValue(s, exact, nil)
	if err != nil || len(p) != MaxStructureBytes {
		t.Fatalf("boundary packed size = %d, %v", len(p), err)
	}
	pts := []ValuePoint{{"ok", 1, exact}, {"bad", 2, obj(large[:MaxTextBytes-10])}}
	if err := db.enqueueText(pts, 0); !errors.Is(err, ErrStructureTooLong) {
		t.Fatalf("aggregate limit: %v", err)
	}
	if db.cat.count() != 0 || db.ingest.active != nil {
		t.Fatal("failed batch mutated the table")
	}
}
