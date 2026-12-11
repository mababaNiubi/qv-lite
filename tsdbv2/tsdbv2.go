// Package tsdbv2 提供嵌入式时序存储。
//
// Open 打开一张独立浮点表。OpenStore 打开多库多表实例，每个库内的表共享 WAL。
// 时间戳使用 Unix 纳秒。WriteBatch 成功表示整批已接收，查询等待已接收批次发布。
// 对反复出现的 tag，可先 PrepareTags 再用 WriteBatchRefs 或 WriteRef 写入，省去每点
// 的 tag 查找；句柄只在当前打开的表内有效，关闭或重开目录后必须重新准备。
// 需要等待日志同步时调用 Sync，需要将已接收数据刷成分区文件时调用 Flush。
package tsdbv2

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"

type (
	DB         = engine.DB         // 单表引擎。
	Store      = engine.Store      // 多库实例及其资源所有者。
	Database   = engine.Database   // 持有库级 WAL 的命名库。
	FloatTable = engine.FloatTable // 命名库内的浮点表句柄。
	ValueTable = engine.ValueTable // 命名库内保留值类型的表句柄。

	Point       = engine.Point       // 提交给浮点表的点。
	Sample      = engine.Sample      // 从浮点表读出的点。
	ValuePoint  = engine.ValuePoint  // 提交给类型化表的点。
	ValueSample = engine.ValueSample // 从类型化表读出的点。
	SeriesRef   = engine.SeriesRef   // 当前打开的表内预解析的序列句柄。
	RefPoint    = engine.RefPoint    // 按预解析序列句柄提交的浮点。

	Options          = engine.Options          // 表配置和实例级默认配置。
	SyncLevel        = engine.SyncLevel        // WAL 同步配置。
	TableKind        = engine.TableKind        // 表的逻辑值类型。
	Field            = engine.Field            // 结构表的字段定义。
	TableDefinition  = engine.TableDefinition  // 保存于库目录中的表定义。
	Stats            = engine.Stats            // 刷出、合并和归档统计。
	WriteBufferStats = engine.WriteBufferStats // 独立表的写入额度统计。
	CommitStep       = engine.CommitStep       // 用于故障注入的提交阶段。
)

const (
	SyncOff      = engine.SyncOff
	SyncBuffered = engine.SyncBuffered
	Synced       = engine.Synced

	FloatKind     = engine.FloatKind
	IntKind       = engine.IntKind
	BoolKind      = engine.BoolKind
	StringKind    = engine.StringKind
	UnknownKind   = engine.UnknownKind
	StructureKind = engine.StructureKind

	MaxTextBytes      = engine.MaxTextBytes
	MaxStructureBytes = engine.MaxStructureBytes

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
	ErrInvalidSeriesRef       = engine.ErrInvalidSeriesRef
	ErrManagedTable           = engine.ErrManagedTable
	ErrNegativeTime           = engine.ErrNegativeTime
	ErrPartitionInterval      = engine.ErrPartitionInterval
	ErrPreparedNotFloat       = engine.ErrPreparedNotFloat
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

// Open 恢复指定目录下的独立浮点表并启动写入和刷出协程。
func Open(dir string, opts Options) (*DB, error) {
	return engine.Open(dir, opts)
}

// OpenStore 打开多库多表实例。调用者通过 Store.Close 统一关闭库表。
func OpenStore(dir string, opts Options) (*Store, error) {
	return engine.OpenStore(dir, opts)
}
