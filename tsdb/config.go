package tsdb

import (
	"time"
)

// WalConfig bounds the write-ahead log: its total size, file count and read
// cache. Zero values take the defaults described on each field.
type WalConfig struct {
	// MaxFileSize is the maximum size of the WAL cache in bytes. Default 64M.
	MaxFileSize int64 `json:"max_file_size"`
	// MaxFileNumber is the maximum number of WAL files.
	MaxFileNumber int `json:"max_file_number"`
	// CloseBuffer disables the in-memory WAL read cache when true; queries read
	// WAL files directly in that mode.
	CloseBuffer bool `json:"close_buffer"`
	// MaxBufferBatchSize is the chunk capacity of the WAL read cache. Write
	// accumulation is configured independently by IngestConfig. Default 4096.
	MaxBufferBatchSize int `json:"max_buffer_batch_size"`
}

// IngestConfig controls the table-level sharded MemTable that sits in front of
// the WAL. Points are accumulated without resolving tagCode, then active
// buffers are swapped and prepared asynchronously when either the point limit
// or flush interval is reached.
type IngestConfig struct {
	// Shards is the number of independently locked tag shards. It is rounded up
	// to a power of two. Default 16.
	Shards int `json:"shards"`
	// MaxBatchSize triggers an asynchronous buffer swap after this many active
	// points. Default 4096.
	MaxBatchSize int `json:"max_batch_size"`
	// FlushIntervalMs is the maximum time a point waits in the active MemTable.
	// Default 5ms.
	FlushIntervalMs int64 `json:"flush_interval_ms"`
	// QueueSize bounds the number of frozen batches waiting for the WAL writer.
	// Normal writes are independent of queue occupancy; callers wait only if a
	// stalled trigger lets the active maps grow past two batches. Default 8.
	QueueSize int `json:"queue_size"`
}

// setDefaultValues fills unset ingest settings and rounds Shards up to a power
// of two.
func (config *IngestConfig) setDefaultValues() {
	if config.Shards <= 0 {
		config.Shards = 16
	}
	config.Shards = nextPowerOfTwo(config.Shards)
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = 4096
	}
	if config.FlushIntervalMs <= 0 {
		config.FlushIntervalMs = 5
	}
	if config.QueueSize <= 0 {
		config.QueueSize = 8
	}
}

// setDefaultValues fills unset WAL limits.
func (config *WalConfig) setDefaultValues() {
	if config.MaxFileSize <= 0 {
		config.MaxFileSize = 64 * 1024 * 1024
	}
	if config.MaxBufferBatchSize <= 0 {
		config.MaxBufferBatchSize = 4096
	}
	// The WAL needs at least two files to rotate: NeedFlush reports len > 1,
	// and the backpressure path drains by flushing every complete file. With a
	// limit of 1 the file can never rotate, so once it fills, writes latch
	// ErrorWALCacheFull forever — including after a restart.
	if config.MaxFileNumber == 1 {
		config.MaxFileNumber = 2
	}
}

// Config opens a database: where it lives plus the write, flush, retention and
// query limits. Zero values take the defaults described on each field; see
// Open.
type Config struct {
	// Path is the path to the database.
	Path string `json:"path"`
	// WalConfig groups WAL-related settings.
	WalConfig WalConfig `json:"wal_config"`
	// IngestConfig configures the sharded table-level write buffer in front of
	// the WAL.
	IngestConfig IngestConfig `json:"ingest_config"`
	// maxSegmentSize is the maximum size of a segment in bytes.
	// Default 64M
	MaxSegmentSize int64 `json:"max_segment_size"`
	// MaxSegmentTimeInterval is the maximum time interval of a segment.
	// Default 0 no restrictions
	MaxSegmentTimeInterval int64 `json:"max_segment_time_interval"`
	//Maximum storage time, data much larger than the current time is not allowed to be stored
	//Default 1h(s)
	MaxStorageTime int64 `json:"max_storage_time"`
	// ExpirationMinuteTime is the expiration time of the data in minutes
	// Default 0 is doing not expire data
	ExpirationMinuteTime int64 `json:"data_expiration_time"`
	// DedupWindowMs is the deduplication window in milliseconds.
	// If the same value is written for a tag within this window, the write is skipped.
	// Default 0 disables deduplication.
	DedupWindowMs int64 `json:"dedup_window_ms"`
	// MinIntervalMs is the minimum time interval between consecutive writes in milliseconds.
	// If a new data point is too close to the previous one (regardless of value), it is skipped.
	// Default 0 disables this check.
	MinIntervalMs int64 `json:"min_interval_ms"`
	// SecondaryCompressionName is the block compression algorithm: "zstd", "lz4", "snappy", "gzip", "none".
	// Default "zstd".
	SecondaryCompressionName string `json:"secondary_compression_name"`

	// AsyncFlush enables asynchronous flushCache processing. When true, WAL data
	// is encoded and flushed to disk segments in a background goroutine instead
	// of blocking the write path. Failed flushes are retried on the next trigger
	// since the data stays in the WAL until a successful flush. Default false.
	AsyncFlush bool `json:"async_flush"`
	// AsyncCleanup enables asynchronous periodic cleanup of expired data files.
	// When true, expired segments are removed by a background goroutine on a
	// fixed interval instead of inline during each write. Default false.
	AsyncCleanup bool `json:"async_cleanup"`
	// CleanupIntervalSeconds is the interval, in seconds, between periodic
	// cleanup sweeps when AsyncCleanup is enabled. An initial sweep runs
	// immediately on startup. Default 60.
	CleanupIntervalSeconds int64 `json:"cleanup_interval_seconds"`
	// TagCacheSlots 是每个表的 tag→code 热缓存槽数(直接映射, 需为 2 的幂)。
	// 默认 65536。tag 基数大且轮询写入时, 槽数过小会导致缓存 miss 抖动
	// (每次 miss 都回查 SyncMap 并回填 Store), 显著拖慢写入; 增大可提升
	// 高基数写入性能。内存开销约 8B×slots + 24B×活跃tag数, 65536 槽上限
	// 约 2MB, 可忽略。非 2 的幂会自动向上取整。
	TagCacheSlots int `json:"tag_cache_slots"`

	// QueryTimeout 是单次查询（物化 Query/QueryAll/QueryWindow 与流式
	// QueryIter）的最长执行时间。默认 60s；传负值表示不限制。超时返回
	// context.DeadlineExceeded（物化路径）或迭代器的 ctx 错误。
	// 检查粒度为每 4096 点一次，超时响应延迟 ≤ 一个检查周期。
	QueryTimeout time.Duration `json:"query_timeout"`

	// MaxQueryPoints 是单次物化查询（Query/QueryAll/QueryWindow）允许返回的
	// 最大点数。默认 1_000_000（1M 点 ≈ 40MB）；传负值表示不限制。
	// 超过即返回 ErrorQueryResultLimitExceeded——防止大结果查询无限分配内存。
	MaxQueryPoints int64 `json:"max_query_points"`
}

const (
	// defaultMaxQueryPoints 是物化查询的默认结果上限（1M 点 ≈ 40MB）。
	defaultMaxQueryPoints = 1_000_000
	// defaultQueryTimeout 是单次查询的默认超时。
	defaultQueryTimeout = 60 * time.Second
)
