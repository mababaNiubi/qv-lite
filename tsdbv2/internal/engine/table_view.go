package engine

import (
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

// TableKind names the logical value type independently of its disk encoding.
type TableKind string

const (
	FloatKind     TableKind = "float"
	IntKind       TableKind = "int"
	BoolKind      TableKind = "bool"
	StringKind    TableKind = "string"
	UnknownKind   TableKind = "unknown"
	StructureKind TableKind = "structure"
)

var ErrTableKind = errors.New("tsdbv2: unsupported or mismatched table kind")
var ErrValueType = errors.New("tsdbv2: value cannot be converted to table type")
var ErrIntegerRange = errors.New("tsdbv2: signed integer out of range")
var ErrTextTooLong = errors.New("tsdbv2: string exceeds maximum stored byte length")

func (k TableKind) codecKind() (columncodec.Kind, error) {
	switch k {
	case FloatKind:
		return columncodec.Float64, nil
	case IntKind:
		return columncodec.Int64, nil
	case BoolKind:
		return columncodec.Bool, nil
	case StringKind:
		return columncodec.String, nil
	case UnknownKind:
		return qvp.Dynamic, nil
	case StructureKind:
		return qvp.Structure, nil
	default:
		return 0, fmt.Errorf("%w: %q", ErrTableKind, k)
	}
}

type ValuePoint struct {
	Tag       string
	Timestamp int64
	Value     variant.Variant
}

type ValueSample struct {
	Tms   int64
	Value variant.Variant
}

// ValueTable exposes the declared type at both query boundaries. Its owner
// closes it after draining accepted writes.
type ValueTable interface {
	Write(tag string, ts int64, value variant.Variant) error
	WriteBatch([]ValuePoint) error
	Sync() error
	Flush() error
	Query(tag string, start, end int64) ([]ValueSample, error)
	QueryLatest(tag string) (ValueSample, bool, error)
	Expire(ts int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

type valueTableView struct {
	engine *Table
	kind   columncodec.Kind
}

func (v valueTableView) Write(tag string, ts int64, val variant.Variant) error {
	return v.WriteBatch([]ValuePoint{{tag, ts, val}})
}
func (v valueTableView) WriteBatch(pts []ValuePoint) error { return v.engine.writeValueBatch(pts) }
func (v valueTableView) Sync() error                       { return v.engine.Sync() }
func (v valueTableView) Flush() error                      { return v.engine.Flush() }
func (v valueTableView) Expire(ts int64) (int, error)      { return v.engine.Expire(ts) }

func (v valueTableView) WriteBufferStats() WriteBufferStats { return v.engine.WriteBufferStats() }
func (v valueTableView) Stats() Stats                       { return v.engine.Stats() }
func (v valueTableView) PartCount() int                     { return v.engine.PartCount() }

func (v valueTableView) sample(s wordSample) ValueSample {
	var value variant.Variant
	switch v.kind {
	case columncodec.Float64:
		value = variant.NewFloat64(math.Float64frombits(s.V))
	case columncodec.Int64:
		value = variant.NewInt64(int64(s.V))
	case columncodec.Bool:
		value = variant.NewBool(s.V != 0)
	}
	return ValueSample{Tms: s.Tms, Value: value}
}

func (v valueTableView) Query(tag string, start, end int64) ([]ValueSample, error) {
	if qvp.VariablePayload(v.kind) {
		texts, err := v.engine.queryPayload(tag, start, end)
		if err != nil || len(texts) == 0 {
			return nil, err
		}
		out := make([]ValueSample, len(texts))
		schema := v.engine.schema.Load()
		for i, s := range texts {
			out[i], err = v.payloadSample(s, schema)
			if err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	words, err := v.engine.queryWords(tag, start, end)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]ValueSample, len(words))
	for i, word := range words {
		out[i] = v.sample(word)
	}
	return out, nil
}

func (v valueTableView) QueryLatest(tag string) (ValueSample, bool, error) {
	if qvp.VariablePayload(v.kind) {
		s, ok, err := v.engine.queryLatestPayload(tag)
		if err != nil || !ok {
			return ValueSample{}, ok, err
		}
		value, err := v.payloadSample(s, v.engine.schema.Load())
		return value, err == nil, err
	}
	s, ok, err := v.engine.queryLatestWord(tag)
	if err != nil || !ok {
		return ValueSample{}, ok, err
	}
	return v.sample(s), true, nil
}

func (v valueTableView) payloadSample(s payloadSample, schema *tableSchema) (ValueSample, error) {
	if v.kind == columncodec.String {
		return ValueSample{Tms: s.Tms, Value: variant.NewString(s.V)}, nil
	}
	value, err := unpackTableValue(schema, s.V)
	return ValueSample{Tms: s.Tms, Value: value}, err
}

// Fixed string tables accept scalar text conversions. Maps and lists have
// their own logical types. The limit applies after conversion, in bytes.
func valueText(v variant.Variant) (string, error) {
	var text string
	switch v.Type() {
	case variant.TypeString, variant.TypeBool, variant.TypeInt64:
		text = v.AsString()
	case variant.TypeUInt64:
		u, _ := v.AsUInt64()
		text = strconv.FormatUint(u, 10)
	case variant.TypeFloat64:
		f, _ := v.AsFloat64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", ErrValueType
		}
		text = v.AsString()
	default:
		return "", ErrValueType
	}
	if len(text) > MaxTextBytes {
		return "", ErrTextTooLong
	}
	return text, nil
}

// valueWord is the public conversion boundary. Words above it in the write,
// scan, compaction and recovery paths always have their table's native type.
func valueWord(kind columncodec.Kind, v variant.Variant) (uint64, error) {
	if v.Type() == variant.TypeEmpty {
		return 0, ErrValueType
	}
	switch kind {
	case columncodec.Int64:
		switch v.Type() {
		case variant.TypeString:
			i, err := parseIntegerText(v.AsString())
			return uint64(i), err
		case variant.TypeUInt64:
			u, err := v.AsUInt64()
			if err != nil {
				return 0, ErrValueType
			}
			if u > math.MaxInt64 {
				return 0, ErrIntegerRange
			}
			return u, nil
		case variant.TypeFloat64:
			f, _ := v.AsFloat64()
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return 0, ErrValueType
			}
			if f < -0x1p63 || f >= 0x1p63 {
				return 0, ErrIntegerRange
			}
			return uint64(int64(f)), nil
		default:
			i, err := v.AsInt64()
			if err != nil {
				return 0, ErrValueType
			}
			return uint64(i), nil
		}
	case columncodec.Bool:
		if v.Type() == variant.TypeFloat64 {
			f, _ := v.AsFloat64()
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return 0, ErrValueType
			}
		}
		b, err := v.AsBool()
		if err != nil {
			return 0, ErrValueType
		}
		if b {
			return 1, nil
		}
		return 0, nil
	case columncodec.Float64:
		f, err := v.AsFloat64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, ErrValueType
		}
		return math.Float64bits(f), nil
	}
	return 0, ErrTableKind
}
