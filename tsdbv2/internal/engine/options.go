package engine

import "time"

// SyncLevel 控制 WAL 的后台同步方式。
type SyncLevel uint8

const (
	SyncOff      SyncLevel = iota // 关闭自动同步
	SyncBuffered                  // 追加交给操作系统缓存，关闭时同步
	Synced                        // 每个 SyncInterval 执行一次分组同步
)

// Options 配置独立表，或者设置命名库与表的默认值。
type Options struct {
	// WriteBufferBytes 限定独立浮点表的接入缓冲、WAL 工作区和仍被引用的内存表。
	// 为零时沿用普通队列和封表阈值。序列目录、查询结果及归档编码另行占用内存。
	WriteBufferBytes int64
	// WALBudgetBytes 是每个命名库共享 WAL 的准入阈值，默认 256 MiB。
	// 已接收的批次继续处理，因此保留字节数可以短暂超过阈值。
	WALBudgetBytes int64
	// PartitionInterval is the length of one time partition. Expiry drops
	// whole partitions.
	PartitionInterval time.Duration
	// MemtableBytes seals the active memtable once it holds this many bytes.
	MemtableBytes int64
	// FlushInterval seals the active memtable when it is this old. Negative
	// disables sealing by age.
	FlushInterval time.Duration
	// Retention sets a time-based write cutoff and advances expiry at Open.
	// Zero disables it; a cutoff already published by Expire still applies.
	Retention time.Duration
	// Sync is the WAL durability level.
	Sync SyncLevel
	// SyncInterval is the group-commit period of Synced.
	SyncInterval time.Duration
	// MaxParts is the number of parts a partition may hold before they are
	// merged back into one.
	MaxParts int
	// CompressWorkers is the number of goroutines compressing frames during
	// a flush. Zero or one compresses on the flush goroutine.
	CompressWorkers int
	// IngestBlock 是写线程单次接收块的目标点数，默认 2048。
	// 超过目标的合法批次保留完整边界。查询等待此前接收的批次追加日志并发布。
	IngestBlock int
	// FloatPrecision is the decimal precision applied on write. Standalone
	// float tables support 0–7; named tables support 0–19.
	// Zero keeps the original float64 bits. Reads see the same precision in
	// memory, in the WAL, and in each part's QVC value columns.
	FloatPrecision int
	// FrameCacheBytes bounds decoded foreground query frames per database.
	// Zero selects 4 MiB. A negative value disables the cache.
	FrameCacheBytes int
}

func (o *Options) setDefaults() {
	o.setTableDefaults(maxScale)
}

const maxManagedPrecision = 19

func (o *Options) setTableDefaults(precisionLimit int) {
	if o.FrameCacheBytes == 0 {
		o.FrameCacheBytes = 4 << 20
	}
	if o.PartitionInterval <= 0 {
		o.PartitionInterval = time.Hour
	}
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 32 << 20
	}
	if o.FlushInterval == 0 {
		o.FlushInterval = 120 * time.Second
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = time.Second
	}
	if o.MaxParts <= 0 {
		o.MaxParts = 32
	}
	o.CompressWorkers = min(max(o.CompressWorkers, 0), 32)
	o.FloatPrecision = min(max(o.FloatPrecision, 0), precisionLimit)
	if o.IngestBlock <= 0 {
		o.IngestBlock = 2048
	}
}
