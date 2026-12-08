package engine

import (
	"math"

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
	c, err := parseCell(packed)
	if err != nil || c.kind == cellNull {
		return variant.Variant{}, errCorrupt
	}
	return readFieldCell(c, schema.Kind, schema.Fields, materialize)
}

func readFieldCell(c cell, kind TableKind, fields []Field, materialize bool) (variant.Variant, error) {
	var zero variant.Variant
	if c.kind == cellNull {
		return variant.NewEmpty(), nil
	}
	switch kind {
	case StructureKind:
		if c.kind != cellStruct {
			return zero, errCorrupt
		}
		var obj map[string]variant.Variant
		if materialize {
			obj = make(map[string]variant.Variant)
		}
		err := walkFields(c.text, func(id uint32, child cell) error {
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
		if c.kind == cellStruct {
			return zero, errCorrupt
		}
	case FloatKind:
		if c.kind != cellFloat {
			return zero, errCorrupt
		}
	case IntKind:
		if c.kind != cellInt {
			return zero, errCorrupt
		}
	case BoolKind:
		if c.kind != cellBool {
			return zero, errCorrupt
		}
	case StringKind:
		if c.kind != cellString {
			return zero, errCorrupt
		}
	default:
		return zero, errCorrupt
	}
	if !materialize {
		return zero, nil
	}
	switch c.kind {
	case cellInt:
		return variant.NewInt64(int64(c.word)), nil
	case cellUInt:
		return variant.NewUInt64(c.word), nil
	case cellFloat:
		return variant.NewFloat64(math.Float64frombits(c.word)), nil
	case cellBool:
		return variant.NewBool(c.word != 0), nil
	case cellString:
		return variant.NewString(c.text), nil
	}
	return zero, errCorrupt
}
