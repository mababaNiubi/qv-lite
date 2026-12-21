package engine

import (
	"context"
	"errors"
	"time"

	"github.com/mababaNiubi/variant"
)

// 本文件是条件过滤、聚合查询与查询护栏的统一门面定义（对应外部包 tsdbv2/tsdbv2.go）。
// 命名贴近 V1（ConditionOperator / LogicalOperator / Condition / LogicalCondition / QueryOptions），
// 底层实现分别见 query_scan.go、query_filter.go 与 query_aggregate.go。

var (
	// ErrInvalidCondition 表示过滤条件包含非法操作符、空逻辑子条件或不可比较的右值。
	ErrInvalidCondition = errors.New("tsdbv2: invalid query condition")
	// ErrInvalidWindowSize 表示窗口聚合时间长度 <= 0。
	ErrInvalidWindowSize = errors.New("tsdbv2: window size must be positive")
	// ErrQueryLimitExceeded 表示单次查询返回点数或窗口数超过 QueryOptions.MaxPoints。
	ErrQueryLimitExceeded = errors.New("tsdbv2: query result limit exceeded")
)

// ConditionOperator 是单个值过滤条件的比较符。
type ConditionOperator string

const (
	OpEqual              ConditionOperator = "="
	OpNotEqual           ConditionOperator = "!="
	OpGreaterThan        ConditionOperator = ">"
	OpGreaterThanOrEqual ConditionOperator = ">="
	OpLessThan           ConditionOperator = "<"
	OpLessThanOrEqual    ConditionOperator = "<="
)

// LogicalOperator 组合多个子过滤条件。
type LogicalOperator string

const (
	LogicalAnd LogicalOperator = "and"
	LogicalOr  LogicalOperator = "or"
	LogicalNot LogicalOperator = "not"
)

// Filter 是可组合的强类型值过滤条件接口（由 Condition 与 LogicalCondition 实现）。
type Filter interface {
	isFilter()
}

// Condition 比较单个点值（标量表 Field 留空 ""；结构表支持点号路径，如 "sensor.temp"）。
// 结构表遇缺失字段或中间节点非对象时，视为不匹配跳过该点，不中断整次查询。
type Condition struct {
	Field    string
	Operator ConditionOperator
	Value    variant.Variant
}

func (Condition) isFilter() {}

// LogicalCondition 用 AND / OR / NOT 组合子条件（NOT 必须恰好包含 1 个子条件）。
type LogicalCondition struct {
	Op    LogicalOperator
	Conds []Filter
}

func (LogicalCondition) isFilter() {}

// Cond 构造单个字段比较条件（标量表 field 传 ""）。
func Cond(field string, op ConditionOperator, value variant.Variant) Condition {
	return Condition{Field: field, Operator: op, Value: value}
}

// And 构造逻辑与条件。
func And(conds ...Filter) LogicalCondition {
	return LogicalCondition{Op: LogicalAnd, Conds: conds}
}

// Or 构造逻辑或条件。
func Or(conds ...Filter) LogicalCondition {
	return LogicalCondition{Op: LogicalOr, Conds: conds}
}

// Not 构造逻辑非条件。
func Not(cond Filter) LogicalCondition {
	return LogicalCondition{Op: LogicalNot, Conds: []Filter{cond}}
}

// QueryOptions 控制条件过滤、分页、结果上限与超时取消。
type QueryOptions struct {
	Filter    Filter          // nil 表示不过滤
	Limit     int             // <=0 表示不限返回数量
	Offset    int             // 跳过前 Offset 个匹配点或窗口
	MaxPoints int             // <=0 表示不限；超过则返回 ErrQueryLimitExceeded
	Ctx       context.Context // nil 表示不设取消/超时
}

// AggregateFunc 指定时间窗口聚合函数。
type AggregateFunc uint8

const (
	AggAvg AggregateFunc = iota
	AggMin
	AggMax
	AggSum
	AggCount
	AggFirst
	AggLast
)

// WindowSample 是一个自然时间桶对齐（ts / window * window）的窗口聚合结果。
type WindowSample struct {
	Tms   int64           // 窗口起点时间戳（对齐到 window 整数倍）
	Value variant.Variant // 聚合值（AggCount 为 int64；其余随表类型或数值计算结果）
	Count int64           // 参与本窗口聚合的点数
}

// AggregateResult 是全区间单次扫描聚合结果。
type AggregateResult struct {
	Count    int64
	HasValue bool            // 是否有有效数值参与 Min/Max/Sum/Avg 计算（浮点跳过 NaN）
	Min      variant.Variant // 最小值（Int64 表保持 int64 精度；Float64 跳过 NaN）
	MinTms   int64
	Max      variant.Variant
	MaxTms   int64
	Sum      float64
	Avg      float64
	First    variant.Variant
	FirstTms int64
	Last     variant.Variant
	LastTms  int64
}

// 确保 time.Duration 被引用（便于阅读者核对 QueryWindow 单位为 time.Duration）。
var _ = time.Duration(0)
