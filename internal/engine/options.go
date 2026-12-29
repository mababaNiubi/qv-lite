package engine

import "time"

// SyncLevel 控制库级共享 WAL 的后台同步方式。
type SyncLevel uint8

const (
	SyncOff      SyncLevel = iota // 关闭自动同步（刷盘推进 MANIFEST 前仍会同步被覆盖段）
	SyncBuffered                  // 追加交给操作系统页缓存，关表/关库时同步
	Synced                        // 每个 SyncInterval 执行一次分组同步
)

// Options 设置库与表的默认配置项。
// 注意区分两个完全独立的预算字段：
//   - WriteBufferBytes：单张定长表的【内存】预算（见 table_mem_budget.go）；
//   - WALBudgetBytes：  单个命名库共享 wal/ 目录的【磁盘】预算（见 database_journal.go）。
type Options struct {
	// MaxResidentTables 为整个 Store 的常驻表软目标。正值启用冷表回收，忙表允许暂时超出。
	MaxResidentTables int
	// StoreMemtableBytes 为实例已发布活动表的结构容量和变长正文软目标。
	// 超出时优先刷出较冷的表，0 禁用。封存、旧视图与目录另计。
	StoreMemtableBytes int64
	// TableIdleTimeout 为表空闲回收时间。正值启用按期检查，0 禁用。
	TableIdleTimeout time.Duration
	// StoreFrameCacheBytes 为实例解压帧有效载荷总上限。0 仅使用每表上限。
	StoreFrameCacheBytes int
	resources            *resourceManager
	// WriteBufferBytes 限定每张定长表（Float/Int/Bool）的接入缓冲、WAL 工作区及仍被引用的内存表。
	// 为 0 表示不启用预算（沿用普通队列和封表阈值）；变长表会自动忽略此项。
	// 序列目录、查询结果及归档编码缓冲区另行占用内存。
	WriteBufferBytes int64
	// WALBudgetBytes 是每个命名库共享 WAL 的磁盘准入硬水位，默认 256 MiB（75% 软水位开始主动刷表）。
	// 已接收批次会继续处理，因此实际保留字节数可短暂超过阈值。
	WALBudgetBytes int64
	// PartitionInterval 为单个时间分区的长度（默认 1 小时）；Expire 按整分区淘汰数据。
	PartitionInterval time.Duration
	// MemtableBytes 为活动表结构容量加变长正文的软阈值（默认 32 MiB）。整块发布后检查，允许跨过阈值。
	// 启用写预算时，若预判本块会因溢出数组翻倍达到目标，可在整块写入前封表。
	// 变长表同时复用该值作为单个接入块的字节软上限（ingestTextLimit）和大 WAL 构帧缓冲释放阈值。
	MemtableBytes int64
	// FlushInterval 为活动内存表按表龄封表阈值（默认 120s）；负数禁用按表龄封表。
	FlushInterval time.Duration
	// Retention 设置基于时间的写入下界并在 Open 时推进过期线；为 0 禁用（已通过 Expire 发布的下界仍生效）。
	Retention time.Duration
	// Sync 控制共享 WAL 的持久化同步策略。
	Sync SyncLevel
	// SyncInterval 为 Synced 模式下的分组同步周期（默认 1s）。
	SyncInterval time.Duration
	// 分层合并优先选相近规模的连续区，超过上限时强制缩减。小上限仅用于测试。
	maxParts int
	// CompressWorkers 为单次刷盘/合并的并发压缩协程数（0 或 1 表示在调用协程原地压缩，上限 32）。
	CompressWorkers int
	// ingestBlockRows 是接入块的目标点数（默认 2048）。
	// 单批超过该值时保留完整边界绝不拆批；查询会先等待此前接收批次写 WAL 并 Publish。
	ingestBlockRows int
	// FloatPrecision 是浮点表写入时的十进制小数精度（0 表示无损保留原 float64 位，范围 0–19）。
	FloatPrecision int
	// FrameCacheBytes 限定每张表前台查询解压帧 LRU 缓存上限（0 取默认 4 MiB；负数禁用）。
	FrameCacheBytes int
}

const maxManagedPrecision = 19

func (o *Options) setDefaults() {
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
	if o.maxParts <= 0 {
		o.maxParts = 32
	}
	o.CompressWorkers = min(max(o.CompressWorkers, 0), 32)
	o.FloatPrecision = min(max(o.FloatPrecision, 0), maxManagedPrecision)
	if o.ingestBlockRows <= 0 {
		o.ingestBlockRows = 2048
	}
}
