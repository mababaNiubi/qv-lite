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

// 本文件集中定义库级门面共用的表类型枚举、点/样本/预解析句柄值类型、
// Variant 写入转换边界，以及 *Table 上的内部类型化查询解码辅助方法。
//
// 设计原则：
//   - 对外绝不暴露任何 *Table 句柄接口（所有读写、查询、维护统一通过 Database / DB 入口管控）。
//   - SeriesRef 为不透明值句柄，仍须传回所属 Database 调用，由库层校验归属、关闭状态与表类型。
//   - valueWord / valueText 是通用 Variant 写入的唯一转换边界：进入接入队列、内存表、压缩、归档与恢复的
//     数据必然已经是该表声明的原生类型表示。

// TableKind 表示表的逻辑值类型（与底层磁盘列编码解耦）。
type TableKind string

const (
	FloatKind     TableKind = "float"
	IntKind       TableKind = "int"
	BoolKind      TableKind = "bool"
	StringKind    TableKind = "string"
	UnknownKind   TableKind = "unknown"
	StructureKind TableKind = "structure"
)

var (
	ErrTableKind    = errors.New("tsdbv2: unsupported or mismatched table kind")
	ErrValueType    = errors.New("tsdbv2: value cannot be converted to table type")
	ErrIntegerRange = errors.New("tsdbv2: signed integer out of range")
	ErrTextTooLong  = errors.New("tsdbv2: string exceeds maximum stored byte length")
)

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

// -----------------------------------------------------------------------------
// 预解析序列句柄与各类型点/样本定义
// -----------------------------------------------------------------------------

// SeriesRef 是当前打开库表内预解析的不透明序列句柄（关库或重开后失效，零值无效）。
type SeriesRef struct {
	tbl *Table
	s   *series
}

// Point / Sample / RefPoint 为浮点表原生类型（沿用既有命名）。
type Point struct {
	Tag       string
	Timestamp int64 // Unix 纪元起的非负纳秒时间戳
	Value     float64
}

type Sample struct {
	Tms int64
	V   float64
}

type RefPoint struct {
	Ref       SeriesRef
	Timestamp int64
	Value     float64
}

// IntPoint / IntSample / IntRefPoint 为整数表原生类型。
type IntPoint struct {
	Tag       string
	Timestamp int64
	Value     int64
}

type IntSample struct {
	Tms int64
	V   int64
}

type IntRefPoint struct {
	Ref       SeriesRef
	Timestamp int64
	Value     int64
}

// BoolPoint / BoolSample / BoolRefPoint 为布尔表原生类型。
type BoolPoint struct {
	Tag       string
	Timestamp int64
	Value     bool
}

type BoolSample struct {
	Tms int64
	V   bool
}

type BoolRefPoint struct {
	Ref       SeriesRef
	Timestamp int64
	Value     bool
}

// StringPoint / StringSample / StringRefPoint 为字符串表原生类型。
type StringPoint struct {
	Tag       string
	Timestamp int64
	Value     string
}

type StringSample struct {
	Tms int64
	V   string
}

type StringRefPoint struct {
	Ref       SeriesRef
	Timestamp int64
	Value     string
}

// ValuePoint / ValueSample / ValueRefPoint 为通用 Variant 表类型。
type ValuePoint struct {
	Tag       string
	Timestamp int64
	Value     variant.Variant
}

type ValueSample struct {
	Tms   int64
	Value variant.Variant
}

type ValueRefPoint struct {
	Ref       SeriesRef
	Timestamp int64
	Value     variant.Variant
}

// -----------------------------------------------------------------------------
// *Table 内部查询解码辅助（仅供 Database 门面与白盒测试使用）
// -----------------------------------------------------------------------------

func (tbl *Table) queryFloatSamples(tag string, start, end int64) ([]Sample, error) {
	return tbl.Query(tag, start, end)
}

func (tbl *Table) queryFloatSamplesWithOptions(tag string, start, end int64, opts QueryOptions) ([]Sample, error) {
	if tbl.kind != columncodec.Float64 {
		return nil, ErrTableKind
	}
	words, err := tbl.queryWordsWithOptions(tag, start, end, opts)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]Sample, len(words))
	for i, w := range words {
		out[i] = Sample{Tms: w.Tms, V: math.Float64frombits(w.V)}
	}
	return out, nil
}

func (tbl *Table) queryLatestFloatSample(tag string) (Sample, bool, error) {
	return tbl.QueryLatest(tag)
}

func (tbl *Table) queryIntSamples(tag string, start, end int64) ([]IntSample, error) {
	words, err := tbl.queryWords(tag, start, end)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]IntSample, len(words))
	for i, w := range words {
		out[i] = IntSample{Tms: w.Tms, V: int64(w.V)}
	}
	return out, nil
}

func (tbl *Table) queryIntSamplesWithOptions(tag string, start, end int64, opts QueryOptions) ([]IntSample, error) {
	words, err := tbl.queryWordsWithOptions(tag, start, end, opts)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]IntSample, len(words))
	for i, w := range words {
		out[i] = IntSample{Tms: w.Tms, V: int64(w.V)}
	}
	return out, nil
}

func (tbl *Table) queryLatestIntSample(tag string) (IntSample, bool, error) {
	s, ok, err := tbl.queryLatestWord(tag)
	if err != nil || !ok {
		return IntSample{}, ok, err
	}
	return IntSample{Tms: s.Tms, V: int64(s.V)}, true, nil
}

func (tbl *Table) queryBoolSamples(tag string, start, end int64) ([]BoolSample, error) {
	words, err := tbl.queryWords(tag, start, end)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]BoolSample, len(words))
	for i, w := range words {
		out[i] = BoolSample{Tms: w.Tms, V: w.V != 0}
	}
	return out, nil
}

func (tbl *Table) queryBoolSamplesWithOptions(tag string, start, end int64, opts QueryOptions) ([]BoolSample, error) {
	words, err := tbl.queryWordsWithOptions(tag, start, end, opts)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]BoolSample, len(words))
	for i, w := range words {
		out[i] = BoolSample{Tms: w.Tms, V: w.V != 0}
	}
	return out, nil
}

func (tbl *Table) queryLatestBoolSample(tag string) (BoolSample, bool, error) {
	s, ok, err := tbl.queryLatestWord(tag)
	if err != nil || !ok {
		return BoolSample{}, ok, err
	}
	return BoolSample{Tms: s.Tms, V: s.V != 0}, true, nil
}

func (tbl *Table) queryStringSamples(tag string, start, end int64) ([]StringSample, error) {
	texts, err := tbl.queryPayload(tag, start, end)
	if err != nil || len(texts) == 0 {
		return nil, err
	}
	out := make([]StringSample, len(texts))
	for i, s := range texts {
		out[i] = StringSample{Tms: s.Tms, V: s.V}
	}
	return out, nil
}

func (tbl *Table) queryStringSamplesWithOptions(tag string, start, end int64, opts QueryOptions) ([]StringSample, error) {
	texts, err := tbl.queryPayloadWithOptions(tag, start, end, opts)
	if err != nil || len(texts) == 0 {
		return nil, err
	}
	out := make([]StringSample, len(texts))
	for i, s := range texts {
		out[i] = StringSample{Tms: s.Tms, V: s.V}
	}
	return out, nil
}

func (tbl *Table) queryLatestStringSample(tag string) (StringSample, bool, error) {
	s, ok, err := tbl.queryLatestPayload(tag)
	if err != nil || !ok {
		return StringSample{}, ok, err
	}
	return StringSample{Tms: s.Tms, V: s.V}, true, nil
}

func (tbl *Table) queryValueSamples(tag string, start, end int64) ([]ValueSample, error) {
	if qvp.VariablePayload(tbl.kind) {
		texts, err := tbl.queryPayload(tag, start, end)
		return tbl.decodePayloads(texts, err)
	}
	words, err := tbl.queryWords(tag, start, end)
	return tbl.decodeWords(words, err)
}

func (tbl *Table) queryValueSamplesWithOptions(tag string, start, end int64, opts QueryOptions) ([]ValueSample, error) {
	if qvp.VariablePayload(tbl.kind) {
		texts, err := tbl.queryPayloadWithOptions(tag, start, end, opts)
		return tbl.decodePayloads(texts, err)
	}
	words, err := tbl.queryWordsWithOptions(tag, start, end, opts)
	return tbl.decodeWords(words, err)
}

func (tbl *Table) queryLatestValueSample(tag string) (ValueSample, bool, error) {
	if qvp.VariablePayload(tbl.kind) {
		s, ok, err := tbl.queryLatestPayload(tag)
		if err != nil || !ok {
			return ValueSample{}, ok, err
		}
		value, err := tbl.payloadSample(s, tbl.schema.Load())
		return value, err == nil, err
	}
	s, ok, err := tbl.queryLatestWord(tag)
	if err != nil || !ok {
		return ValueSample{}, ok, err
	}
	return ValueSample{Tms: s.Tms, Value: variantFromWord(tbl.kind, s.V)}, true, nil
}

func (tbl *Table) decodeWords(words []wordSample, err error) ([]ValueSample, error) {
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]ValueSample, len(words))
	for i, word := range words {
		out[i] = ValueSample{Tms: word.Tms, Value: variantFromWord(tbl.kind, word.V)}
	}
	return out, nil
}

func (tbl *Table) decodePayloads(texts []payloadSample, err error) ([]ValueSample, error) {
	if err != nil || len(texts) == 0 {
		return nil, err
	}
	out := make([]ValueSample, len(texts))
	schema := tbl.schema.Load()
	for i, s := range texts {
		out[i], err = tbl.payloadSample(s, schema)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (tbl *Table) payloadSample(s payloadSample, schema *tableSchema) (ValueSample, error) {
	if tbl.kind == columncodec.String {
		return ValueSample{Tms: s.Tms, Value: variant.NewString(s.V)}, nil
	}
	value, err := unpackTableValue(schema, s.V)
	return ValueSample{Tms: s.Tms, Value: value}, err
}

// -----------------------------------------------------------------------------
// 写入转换边界：Variant → 内部原生表示
// -----------------------------------------------------------------------------

// valueText 把标量值转为 String 表的存储文本；map/list 有独立复合类型，禁止隐式转字符串。
// MaxTextBytes 限制的是“转换后”的字节长度。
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

// valueWord 把外部 Variant 转成定长表（Int64 / Bool / Float64）的 64 位原生字。
// NaN/Inf 在通用 Variant 写入边界被拒绝（Float64 专用 WriteFloat / WriteFloatBatch 则允许按 raw 区保存）。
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
