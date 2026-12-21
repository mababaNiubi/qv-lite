package engine

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

// 本文件是表级公开接口、点/样本类型与多类型视图的统一门面（对应外部包 tsdbv2/tsdbv2.go）。
//
// 对称设计：
//   - ValueTable（variant.Variant，覆盖全部 6 种表类型）
//   - FloatTable / IntTable / BoolTable / StringTable（原生零装箱强类型句柄）
//   - 5 个表句柄拥有完全对齐的方法集合，均不暴露关闭权（表的生命周期由所属 Database 统一排干关闭）。
//
// 关键不变量：
//   - valueWord / valueText 是 ValueTable 的唯一写入转换边界：进入接入队列、内存表、压缩、归档与恢复的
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

// SeriesRef 是当前打开表内预解析的序列句柄（关表或重开后失效，零值无效）。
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
// 5 个对称表句柄接口（方法列表完全一致）
// -----------------------------------------------------------------------------

// FloatTable 是命名库内浮点表的原生零装箱操作句柄。
type FloatTable interface {
	Write(tag string, ts int64, val float64) error
	WriteBatch([]Point) error
	PrepareTag(string) (SeriesRef, error)
	PrepareTags([]string) ([]SeriesRef, error)
	WriteRef(ref SeriesRef, ts int64, val float64) error
	WriteBatchRefs([]RefPoint) error
	Query(tag string, start, end int64) ([]Sample, error)
	QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]Sample, error)
	QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error)
	Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error)
	QueryLatest(tag string) (Sample, bool, error)
	Sync() error
	Flush() error
	Expire(t int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

// IntTable 是命名库内 64 位整数表的原生零装箱操作句柄。
type IntTable interface {
	Write(tag string, ts int64, val int64) error
	WriteBatch([]IntPoint) error
	PrepareTag(string) (SeriesRef, error)
	PrepareTags([]string) ([]SeriesRef, error)
	WriteRef(ref SeriesRef, ts int64, val int64) error
	WriteBatchRefs([]IntRefPoint) error
	Query(tag string, start, end int64) ([]IntSample, error)
	QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]IntSample, error)
	QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error)
	Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error)
	QueryLatest(tag string) (IntSample, bool, error)
	Sync() error
	Flush() error
	Expire(t int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

// BoolTable 是命名库内布尔表的原生零装箱操作句柄。
type BoolTable interface {
	Write(tag string, ts int64, val bool) error
	WriteBatch([]BoolPoint) error
	PrepareTag(string) (SeriesRef, error)
	PrepareTags([]string) ([]SeriesRef, error)
	WriteRef(ref SeriesRef, ts int64, val bool) error
	WriteBatchRefs([]BoolRefPoint) error
	Query(tag string, start, end int64) ([]BoolSample, error)
	QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]BoolSample, error)
	QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error)
	Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error)
	QueryLatest(tag string) (BoolSample, bool, error)
	Sync() error
	Flush() error
	Expire(t int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

// StringTable 是命名库内字符串表的原生零装箱操作句柄。
type StringTable interface {
	Write(tag string, ts int64, val string) error
	WriteBatch([]StringPoint) error
	PrepareTag(string) (SeriesRef, error)
	PrepareTags([]string) ([]SeriesRef, error)
	WriteRef(ref SeriesRef, ts int64, val string) error
	WriteBatchRefs([]StringRefPoint) error
	Query(tag string, start, end int64) ([]StringSample, error)
	QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]StringSample, error)
	QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error)
	Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error)
	QueryLatest(tag string) (StringSample, bool, error)
	Sync() error
	Flush() error
	Expire(t int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

// ValueTable 向调用方暴露通用 Variant 读写入口（覆盖全部 6 种表类型）；关表由所属 Database 统一执行。
type ValueTable interface {
	Write(tag string, ts int64, value variant.Variant) error
	WriteBatch([]ValuePoint) error
	PrepareTag(string) (SeriesRef, error)
	PrepareTags([]string) ([]SeriesRef, error)
	WriteRef(ref SeriesRef, ts int64, value variant.Variant) error
	WriteBatchRefs([]ValueRefPoint) error
	Query(tag string, start, end int64) ([]ValueSample, error)
	QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]ValueSample, error)
	QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error)
	Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error)
	QueryLatest(tag string) (ValueSample, bool, error)
	Sync() error
	Flush() error
	Expire(ts int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

// -----------------------------------------------------------------------------
// Table 上的浮点查询扩展（供 floatTableView 零包装实现 FloatTable）
// -----------------------------------------------------------------------------

func (tbl *Table) QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]Sample, error) {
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

func (tbl *Table) QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	return tbl.queryWindowTable(tag, start, end, int64(window), fn, opts)
}

func (tbl *Table) Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	return tbl.aggregateTable(tag, start, end, opts)
}

// -----------------------------------------------------------------------------
// 5 个表视图实现（不暴露 Close）
// -----------------------------------------------------------------------------

// floatTableView 仅暴露 FloatTable 接口方法，防止调用方绕过 Database 直接关闭共享日志依赖的表。
type floatTableView struct{ FloatTable }

type intTableView struct{ engine *Table }

func (v intTableView) Write(tag string, ts int64, val int64) error {
	return v.engine.writeIntBatch([]IntPoint{{tag, ts, val}})
}
func (v intTableView) WriteBatch(pts []IntPoint) error            { return v.engine.writeIntBatch(pts) }
func (v intTableView) PrepareTag(tag string) (SeriesRef, error)   { return v.engine.PrepareTag(tag) }
func (v intTableView) PrepareTags(tags []string) ([]SeriesRef, error) {
	return v.engine.PrepareTags(tags)
}
func (v intTableView) WriteRef(ref SeriesRef, ts int64, val int64) error {
	return v.engine.writeIntBatchRefs([]IntRefPoint{{ref, ts, val}})
}
func (v intTableView) WriteBatchRefs(pts []IntRefPoint) error { return v.engine.writeIntBatchRefs(pts) }
func (v intTableView) Query(tag string, start, end int64) ([]IntSample, error) {
	words, err := v.engine.queryWords(tag, start, end)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]IntSample, len(words))
	for i, w := range words {
		out[i] = IntSample{Tms: w.Tms, V: int64(w.V)}
	}
	return out, nil
}
func (v intTableView) QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]IntSample, error) {
	words, err := v.engine.queryWordsWithOptions(tag, start, end, opts)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]IntSample, len(words))
	for i, w := range words {
		out[i] = IntSample{Tms: w.Tms, V: int64(w.V)}
	}
	return out, nil
}
func (v intTableView) QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	return v.engine.queryWindowTable(tag, start, end, int64(window), fn, opts)
}
func (v intTableView) Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	return v.engine.aggregateTable(tag, start, end, opts)
}
func (v intTableView) QueryLatest(tag string) (IntSample, bool, error) {
	s, ok, err := v.engine.queryLatestWord(tag)
	if err != nil || !ok {
		return IntSample{}, ok, err
	}
	return IntSample{Tms: s.Tms, V: int64(s.V)}, true, nil
}
func (v intTableView) Sync() error                        { return v.engine.Sync() }
func (v intTableView) Flush() error                       { return v.engine.Flush() }
func (v intTableView) Expire(t int64) (int, error)        { return v.engine.Expire(t) }
func (v intTableView) WriteBufferStats() WriteBufferStats { return v.engine.WriteBufferStats() }
func (v intTableView) Stats() Stats                       { return v.engine.Stats() }
func (v intTableView) PartCount() int                     { return v.engine.PartCount() }

type boolTableView struct{ engine *Table }

func (v boolTableView) Write(tag string, ts int64, val bool) error {
	return v.engine.writeBoolBatch([]BoolPoint{{tag, ts, val}})
}
func (v boolTableView) WriteBatch(pts []BoolPoint) error           { return v.engine.writeBoolBatch(pts) }
func (v boolTableView) PrepareTag(tag string) (SeriesRef, error)   { return v.engine.PrepareTag(tag) }
func (v boolTableView) PrepareTags(tags []string) ([]SeriesRef, error) {
	return v.engine.PrepareTags(tags)
}
func (v boolTableView) WriteRef(ref SeriesRef, ts int64, val bool) error {
	return v.engine.writeBoolBatchRefs([]BoolRefPoint{{ref, ts, val}})
}
func (v boolTableView) WriteBatchRefs(pts []BoolRefPoint) error {
	return v.engine.writeBoolBatchRefs(pts)
}
func (v boolTableView) Query(tag string, start, end int64) ([]BoolSample, error) {
	words, err := v.engine.queryWords(tag, start, end)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]BoolSample, len(words))
	for i, w := range words {
		out[i] = BoolSample{Tms: w.Tms, V: w.V != 0}
	}
	return out, nil
}
func (v boolTableView) QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]BoolSample, error) {
	words, err := v.engine.queryWordsWithOptions(tag, start, end, opts)
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]BoolSample, len(words))
	for i, w := range words {
		out[i] = BoolSample{Tms: w.Tms, V: w.V != 0}
	}
	return out, nil
}
func (v boolTableView) QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	return v.engine.queryWindowTable(tag, start, end, int64(window), fn, opts)
}
func (v boolTableView) Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	return v.engine.aggregateTable(tag, start, end, opts)
}
func (v boolTableView) QueryLatest(tag string) (BoolSample, bool, error) {
	s, ok, err := v.engine.queryLatestWord(tag)
	if err != nil || !ok {
		return BoolSample{}, ok, err
	}
	return BoolSample{Tms: s.Tms, V: s.V != 0}, true, nil
}
func (v boolTableView) Sync() error                        { return v.engine.Sync() }
func (v boolTableView) Flush() error                       { return v.engine.Flush() }
func (v boolTableView) Expire(t int64) (int, error)        { return v.engine.Expire(t) }
func (v boolTableView) WriteBufferStats() WriteBufferStats { return v.engine.WriteBufferStats() }
func (v boolTableView) Stats() Stats                       { return v.engine.Stats() }
func (v boolTableView) PartCount() int                     { return v.engine.PartCount() }

type stringTableView struct{ engine *Table }

func (v stringTableView) Write(tag string, ts int64, val string) error {
	return v.engine.writeStringBatch([]StringPoint{{tag, ts, val}})
}
func (v stringTableView) WriteBatch(pts []StringPoint) error {
	return v.engine.writeStringBatch(pts)
}
func (v stringTableView) PrepareTag(tag string) (SeriesRef, error) { return v.engine.PrepareTag(tag) }
func (v stringTableView) PrepareTags(tags []string) ([]SeriesRef, error) {
	return v.engine.PrepareTags(tags)
}
func (v stringTableView) WriteRef(ref SeriesRef, ts int64, val string) error {
	return v.engine.writeStringBatchRefs([]StringRefPoint{{ref, ts, val}})
}
func (v stringTableView) WriteBatchRefs(pts []StringRefPoint) error {
	return v.engine.writeStringBatchRefs(pts)
}
func (v stringTableView) Query(tag string, start, end int64) ([]StringSample, error) {
	texts, err := v.engine.queryPayload(tag, start, end)
	if err != nil || len(texts) == 0 {
		return nil, err
	}
	out := make([]StringSample, len(texts))
	for i, s := range texts {
		out[i] = StringSample{Tms: s.Tms, V: s.V}
	}
	return out, nil
}
func (v stringTableView) QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]StringSample, error) {
	texts, err := v.engine.queryPayloadWithOptions(tag, start, end, opts)
	if err != nil || len(texts) == 0 {
		return nil, err
	}
	out := make([]StringSample, len(texts))
	for i, s := range texts {
		out[i] = StringSample{Tms: s.Tms, V: s.V}
	}
	return out, nil
}
func (v stringTableView) QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	return v.engine.queryWindowTable(tag, start, end, int64(window), fn, opts)
}
func (v stringTableView) Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	return v.engine.aggregateTable(tag, start, end, opts)
}
func (v stringTableView) QueryLatest(tag string) (StringSample, bool, error) {
	s, ok, err := v.engine.queryLatestPayload(tag)
	if err != nil || !ok {
		return StringSample{}, ok, err
	}
	return StringSample{Tms: s.Tms, V: s.V}, true, nil
}
func (v stringTableView) Sync() error                        { return v.engine.Sync() }
func (v stringTableView) Flush() error                       { return v.engine.Flush() }
func (v stringTableView) Expire(t int64) (int, error)        { return v.engine.Expire(t) }
func (v stringTableView) WriteBufferStats() WriteBufferStats { return v.engine.WriteBufferStats() }
func (v stringTableView) Stats() Stats                       { return v.engine.Stats() }
func (v stringTableView) PartCount() int                     { return v.engine.PartCount() }

type valueTableView struct {
	engine *Table
	kind   columncodec.Kind
}

func (v valueTableView) Write(tag string, ts int64, val variant.Variant) error {
	return v.WriteBatch([]ValuePoint{{tag, ts, val}})
}
func (v valueTableView) WriteBatch(pts []ValuePoint) error { return v.engine.writeValueBatch(pts) }
func (v valueTableView) PrepareTag(tag string) (SeriesRef, error) {
	return v.engine.PrepareTag(tag)
}
func (v valueTableView) PrepareTags(tags []string) ([]SeriesRef, error) {
	return v.engine.PrepareTags(tags)
}
func (v valueTableView) WriteRef(ref SeriesRef, ts int64, val variant.Variant) error {
	return v.WriteBatchRefs([]ValueRefPoint{{ref, ts, val}})
}
func (v valueTableView) WriteBatchRefs(pts []ValueRefPoint) error {
	return v.engine.writeValueBatchRefs(pts)
}
func (v valueTableView) Sync() error                  { return v.engine.Sync() }
func (v valueTableView) Flush() error                 { return v.engine.Flush() }
func (v valueTableView) Expire(ts int64) (int, error) { return v.engine.Expire(ts) }

func (v valueTableView) WriteBufferStats() WriteBufferStats { return v.engine.WriteBufferStats() }
func (v valueTableView) Stats() Stats                       { return v.engine.Stats() }
func (v valueTableView) PartCount() int                     { return v.engine.PartCount() }

func (v valueTableView) Query(tag string, start, end int64) ([]ValueSample, error) {
	if qvp.VariablePayload(v.kind) {
		texts, err := v.engine.queryPayload(tag, start, end)
		return v.decodePayloads(texts, err)
	}
	words, err := v.engine.queryWords(tag, start, end)
	return v.decodeWords(words, err)
}

func (v valueTableView) QueryWithOptions(tag string, start, end int64, opts QueryOptions) ([]ValueSample, error) {
	if qvp.VariablePayload(v.kind) {
		texts, err := v.engine.queryPayloadWithOptions(tag, start, end, opts)
		return v.decodePayloads(texts, err)
	}
	words, err := v.engine.queryWordsWithOptions(tag, start, end, opts)
	return v.decodeWords(words, err)
}

func (v valueTableView) QueryWindow(tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	return v.engine.queryWindowTable(tag, start, end, int64(window), fn, opts)
}

func (v valueTableView) Aggregate(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	return v.engine.aggregateTable(tag, start, end, opts)
}

func (v valueTableView) decodeWords(words []wordSample, err error) ([]ValueSample, error) {
	if err != nil || len(words) == 0 {
		return nil, err
	}
	out := make([]ValueSample, len(words))
	for i, word := range words {
		out[i] = v.sample(word)
	}
	return out, nil
}

func (v valueTableView) decodePayloads(texts []payloadSample, err error) ([]ValueSample, error) {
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

func (v valueTableView) sample(s wordSample) ValueSample {
	return ValueSample{Tms: s.Tms, Value: variantFromWord(v.kind, s.V)}
}

func (v valueTableView) payloadSample(s payloadSample, schema *tableSchema) (ValueSample, error) {
	if v.kind == columncodec.String {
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
// NaN/Inf 在 ValueTable 边界被拒绝（Float64 专用 WriteBatch 则允许按 raw 区保存）。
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
