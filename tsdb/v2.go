// Package tsdb 提供嵌入式时序存储。
//
// 本文件是外部调用方的唯一公开总入口，按 4 段重导出全部类型、常量与错误：
//  1. 实例与库（Open / DB / OpenStore / Store / Database / DefaultDatabaseName / DefaultTableName）
//  2. 表定义、预解析句柄与各类型点/样本（对外不暴露任何表句柄，所有操作统一经由 DB / Database）
//  3. 条件过滤与聚合查询（QueryOptions / Condition / LogicalCondition / AggregateFunc）
//  4. 配置、统计与错误
package tsdb

import "github.com/mababaNiubi/qv-lite/tsdb/engine"

// -----------------------------------------------------------------------------
// 1. 实例与库
// -----------------------------------------------------------------------------

type (
	DB        = engine.DB        // 单库直开实例（内嵌 *Database 并托管单库 Store 生命周期）。
	Store     = engine.Store     // 多库实例及其资源所有者。
	SyncPoint = engine.SyncPoint // 已发布的表写入前缀，调用 Sync 后确认持久化
	Database  = engine.Database  // 唯一操作门面：持有库级共享 WAL，统一管控建表、读写、查询与维护。
)

const (
	DefaultDatabaseName = engine.DefaultDatabaseName // 单库直开入口 Open 使用的默认库名。
	DefaultTableName    = engine.DefaultTableName    // 通用入口传空表名 "" 时使用的默认动态表名。
)

// Open 打开或初始化一个单库嵌入式实例；调用者通过 DB.Close 统一排干并释放资源。
// 需要一实例多库时，请改用 OpenStore。
func Open(dir string, opts Options) (*DB, error) {
	return engine.Open(dir, opts)
}

// OpenStore 打开多库多表实例。调用者通过 Store.Close 统一关闭库表。
func OpenStore(dir string, opts Options) (*Store, error) {
	return engine.OpenStore(dir, opts)
}

// -----------------------------------------------------------------------------
// 2. 表定义、预解析句柄与各类型点/样本
// -----------------------------------------------------------------------------

type (
	TableKind       = engine.TableKind       // 表的逻辑值类型。
	Field           = engine.Field           // 结构表的字段定义。
	TableDefinition = engine.TableDefinition // 保存于库目录中的表定义。
	SeriesRef       = engine.SeriesRef       // 不透明预解析序列句柄（仍须传回所属 Database 调用，重开后失效）。

	Point    = engine.Point    // 浮点表写入点。
	Sample   = engine.Sample   // 浮点表读取点。
	RefPoint = engine.RefPoint // 浮点表句柄写入点。

	IntPoint    = engine.IntPoint    // 整数表写入点。
	IntSample   = engine.IntSample   // 整数表读取点。
	IntRefPoint = engine.IntRefPoint // 整数表句柄写入点。

	BoolPoint    = engine.BoolPoint    // 布尔表写入点。
	BoolSample   = engine.BoolSample   // 布尔表读取点。
	BoolRefPoint = engine.BoolRefPoint // 布尔表句柄写入点。

	StringPoint    = engine.StringPoint    // 字符串表写入点。
	StringSample   = engine.StringSample   // 字符串表读取点。
	StringRefPoint = engine.StringRefPoint // 字符串表句柄写入点。

	ValuePoint    = engine.ValuePoint    // 通用表写入点。
	ValueSample   = engine.ValueSample   // 通用表读取点。
	ValueRefPoint = engine.ValueRefPoint // 通用表句柄写入点。
)

const (
	FloatKind     = engine.FloatKind
	IntKind       = engine.IntKind
	BoolKind      = engine.BoolKind
	StringKind    = engine.StringKind
	UnknownKind   = engine.UnknownKind
	StructureKind = engine.StructureKind

	MaxTextBytes      = engine.MaxTextBytes
	MaxStructureBytes = engine.MaxStructureBytes
)

// -----------------------------------------------------------------------------
// 3. 条件过滤与聚合查询
// -----------------------------------------------------------------------------

type (
	ConditionOperator = engine.ConditionOperator // 值比较操作符。
	LogicalOperator   = engine.LogicalOperator   // 逻辑组合操作符。
	Filter            = engine.Filter            // 可组合的过滤条件接口。
	Condition         = engine.Condition         // 单个字段/值比较条件。
	LogicalCondition  = engine.LogicalCondition  // AND / OR / NOT 逻辑组合条件。
	QueryOptions      = engine.QueryOptions      // 过滤、分页、结果上限与超时取消。
	AggregateFunc     = engine.AggregateFunc     // 时间窗口聚合函数。
	WindowSample      = engine.WindowSample      // 自然时间桶窗口聚合结果。
	AggregateResult   = engine.AggregateResult   // 全区间单次扫描聚合结果。
)

const (
	OpEqual              = engine.OpEqual
	OpNotEqual           = engine.OpNotEqual
	OpGreaterThan        = engine.OpGreaterThan
	OpGreaterThanOrEqual = engine.OpGreaterThanOrEqual
	OpLessThan           = engine.OpLessThan
	OpLessThanOrEqual    = engine.OpLessThanOrEqual

	LogicalAnd = engine.LogicalAnd
	LogicalOr  = engine.LogicalOr
	LogicalNot = engine.LogicalNot

	AggAvg   = engine.AggAvg
	AggMin   = engine.AggMin
	AggMax   = engine.AggMax
	AggSum   = engine.AggSum
	AggCount = engine.AggCount
	AggFirst = engine.AggFirst
	AggLast  = engine.AggLast
)

var (
	Cond = engine.Cond // 构造单个字段比较条件（标量表 field 传 ""）。
	And  = engine.And  // 构造逻辑与条件。
	Or   = engine.Or   // 构造逻辑或条件。
	Not  = engine.Not  // 构造逻辑非条件。
)

// -----------------------------------------------------------------------------
// 4. 配置、统计与错误
// -----------------------------------------------------------------------------

type (
	Options          = engine.Options          // 表配置和实例级默认配置。
	SyncLevel        = engine.SyncLevel        // WAL 同步配置。
	MemtableStats    = engine.MemtableStats    // 内存表生命周期容量统计
	SealStats        = engine.SealStats        // 封表原因与容量统计
	StoreResources   = engine.StoreResources   // 实例占用与回收计数。
	WriteProgress    = engine.WriteProgress    // 在线写入、背压与合并进度。
	Stats            = engine.Stats            // 刷出、合并和归档统计。
	WriteBufferStats = engine.WriteBufferStats // 定长表的写入额度统计。
	CommitStep       = engine.CommitStep       // 用于故障注入的提交阶段。
)

const (
	SyncOff      = engine.SyncOff
	SyncBuffered = engine.SyncBuffered
	Synced       = engine.Synced

	StepSealed            = engine.StepSealed
	StepPartsWritten      = engine.StepPartsWritten
	StepPartsRenamed      = engine.StepPartsRenamed
	StepManifestCommitted = engine.StepManifestCommitted
	StepSnapshotSwapped   = engine.StepSnapshotSwapped
	StepWALTruncated      = engine.StepWALTruncated
)

var (
	ErrCatalogExists          = engine.ErrCatalogExists
	ErrCatalogName            = engine.ErrCatalogName
	ErrCatalogNotFound        = engine.ErrCatalogNotFound
	ErrClosed                 = engine.ErrClosed
	ErrExpired                = engine.ErrExpired
	ErrFieldDefinition        = engine.ErrFieldDefinition
	ErrIntegerRange           = engine.ErrIntegerRange
	ErrInvalidCondition       = engine.ErrInvalidCondition
	ErrInvalidSeriesRef       = engine.ErrInvalidSeriesRef
	ErrInvalidWindowSize      = engine.ErrInvalidWindowSize
	ErrNegativeTime           = engine.ErrNegativeTime
	ErrPartitionInterval      = engine.ErrPartitionInterval
	ErrPreparedNotFloat       = engine.ErrPreparedNotFloat
	ErrQueryLimitExceeded     = engine.ErrQueryLimitExceeded
	ErrStructureTooLong       = engine.ErrStructureTooLong
	ErrTableInUse             = engine.ErrTableInUse
	ErrTableKind              = engine.ErrTableKind
	ErrTagNotFound            = engine.ErrTagNotFound
	ErrTagTooLong             = engine.ErrTagTooLong
	ErrTextTooLong            = engine.ErrTextTooLong
	ErrUnknownField           = engine.ErrUnknownField
	ErrUnsupportedPartVersion = engine.ErrUnsupportedPartVersion
	ErrUnsupportedWALFormat   = engine.ErrUnsupportedWALFormat
	ErrValueType              = engine.ErrValueType
	ErrWALFrameTooLarge       = engine.ErrWALFrameTooLarge
	ErrWALSequence            = engine.ErrWALSequence
	ErrWriteBatchTooLarge     = engine.ErrWriteBatchTooLarge
	ErrWriteBufferOptions     = engine.ErrWriteBufferOptions
)
