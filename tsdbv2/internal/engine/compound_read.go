package engine

import (
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

func unpackTableValue(schema *tableSchema, packed string) (variant.Variant, error) {
	return readTableCell(schema, packed, true)
}

// WAL replay validates stored types and field IDs against the schema revision
// carried by that record. It can install the already packed bytes directly.
func readTableCell(schema *tableSchema, packed string, materialize bool) (variant.Variant, error) {
	if schema == nil {
		return variant.Variant{}, errCorrupt
	}
	c, err := qvp.ParseCell(packed)
	if err != nil || c.Kind == qvp.CellNull {
		return variant.Variant{}, errCorrupt
	}
	return readFieldCell(c, schema.Kind, schema.Fields, materialize)
}

func readFieldCell(c qvp.Cell, kind TableKind, fields []Field, materialize bool) (variant.Variant, error) {
	var zero variant.Variant
	if c.Kind == qvp.CellNull {
		return variant.NewEmpty(), nil
	}
	switch kind {
	case StructureKind:
		if c.Kind != qvp.CellStruct {
			return zero, errCorrupt
		}
		var obj map[string]variant.Variant
		if materialize {
			obj = make(map[string]variant.Variant)
		}
		err := qvp.WalkFields(c.Text, func(id uint32, child qvp.Cell) error {
			if uint64(id) > uint64(len(fields)) {
				return errCorrupt
			}
			f := fields[id-1]
			v, err := readFieldCell(child, f.Kind, f.Fields, materialize)
			if err == nil && materialize {
				obj[f.Name] = v
			}
			return err
		})
		if err != nil || !materialize {
			return zero, err
		}
		return variant.NewValueMap(obj), nil
	case UnknownKind:
		if c.Kind == qvp.CellStruct {
			return zero, errCorrupt
		}
	case FloatKind:
		if c.Kind != qvp.CellFloat {
			return zero, errCorrupt
		}
	case IntKind:
		if c.Kind != qvp.CellInt {
			return zero, errCorrupt
		}
	case BoolKind:
		if c.Kind != qvp.CellBool {
			return zero, errCorrupt
		}
	case StringKind:
		if c.Kind != qvp.CellString {
			return zero, errCorrupt
		}
	default:
		return zero, errCorrupt
	}
	if !materialize {
		return zero, nil
	}
	switch c.Kind {
	case qvp.CellInt:
		return variant.NewInt64(int64(c.Word)), nil
	case qvp.CellUInt:
		return variant.NewUInt64(c.Word), nil
	case qvp.CellFloat:
		return variant.NewFloat64(math.Float64frombits(c.Word)), nil
	case qvp.CellBool:
		return variant.NewBool(c.Word != 0), nil
	case qvp.CellString:
		return variant.NewString(c.Text), nil
	}
	return zero, errCorrupt
}
