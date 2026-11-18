package tsdb

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/mababaNiubi/qv-lite/container"

	"github.com/mababaNiubi/variant"
)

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

func (config *WalConfig) setDefaultValues() {
	if config.MaxFileSize <= 0 {
		config.MaxFileSize = 64 * 1024 * 1024
	}
	if config.MaxBufferBatchSize <= 0 {
		config.MaxBufferBatchSize = 4096
	}
}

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

const DefaultTableName = "default"

type DB struct {
	tableInfos []TableInfo
	Config
	ssTables container.SyncMap[string, *ssTable]
	// tableCache resolves recent (tableName → table) hits without touching
	// ssTables' map on every Write. Table mappings are permanent once created.
	tableCache container.StringKeyCache[*ssTable]
	ctx        context.Context
	cancel     context.CancelFunc
}

func (db *DB) resolveTableName(name string) string {
	if name == "" {
		return DefaultTableName
	}
	return name
}

func (db *DB) ensureDefaultTable() error {
	if _, ok := db.ssTables.Load(DefaultTableName); ok {
		return nil
	}
	return db.CreateTable(TableInfo{
		ColumnAttribute: ColumnAttribute{
			Name: DefaultTableName,
			Type: ColumnTypeUnknown,
		},
	})
}

func Open(config Config, ctx context.Context) (*DB, error) {
	if len(config.Path) == 0 {
		config.Path = "./qvLite-data"
	}
	if config.SecondaryCompressionName == "" {
		config.SecondaryCompressionName = "zstd"
	}
	config.WalConfig.setDefaultValues()
	config.IngestConfig.setDefaultValues()
	if config.CleanupIntervalSeconds <= 0 {
		config.CleanupIntervalSeconds = 60
	}
	if config.TagCacheSlots <= 0 {
		config.TagCacheSlots = defaultTagCacheSlots
	}
	// 查询护栏默认开启：0 表示"用默认值"，负值表示"不限制"。显式的 0 在历史上
	// 等同无限，这个默认值变化是有意的——大结果查询此前没有任何硬闸门。
	switch {
	case config.MaxQueryPoints == 0:
		config.MaxQueryPoints = defaultMaxQueryPoints
	case config.MaxQueryPoints < 0:
		config.MaxQueryPoints = 0 // 0 在内部表示不限制
	}
	switch {
	case config.QueryTimeout == 0:
		config.QueryTimeout = defaultQueryTimeout
	case config.QueryTimeout < 0:
		config.QueryTimeout = 0
	}
	// StringKeyCache 索引用 &(len-1), 槽数必须是 2 的幂。
	config.TagCacheSlots = nextPowerOfTwo(config.TagCacheSlots)
	db := &DB{
		Config:     config,
		tableCache: *container.NewStringKeyCache[*ssTable](tableCacheSlots),
	}
	db.ctx, db.cancel = context.WithCancel(ctx)
	err := db.BuildTable()
	if err != nil {
		return nil, err
	}
	return db, nil
}

func (db *DB) BuildTable() error {
	metaFilePath := filepath.Join(db.Path, tableInfoFile)
	fileData, err := os.ReadFile(metaFilePath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if fileData != nil {
		if err := json.Unmarshal(fileData, &db.tableInfos); err != nil {
			return err
		}
	}
	config := WalConfig{
		CloseBuffer:        db.WalConfig.CloseBuffer,
		MaxFileNumber:      db.WalConfig.MaxFileNumber,
		MaxBufferBatchSize: db.WalConfig.MaxBufferBatchSize,
		MaxFileSize:        db.WalConfig.MaxFileSize,
	}
	if len(db.tableInfos) > 0 {
		config.MaxFileSize = db.WalConfig.MaxFileSize / int64(len(db.tableInfos))
		config.MaxBufferBatchSize = db.WalConfig.MaxBufferBatchSize / len(db.tableInfos)
	}
	for i := range db.tableInfos {
		tableName := db.tableInfos[i].Name
		table, err := mewSSTable(
			db.tableInfos[i],
			filepath.Join(db.Path, tableName),
			db.MaxSegmentSize,
			db.MaxSegmentTimeInterval*int64(time.Second),
			db.ExpirationMinuteTime*int64(time.Minute),
			db.DedupWindowMs*int64(time.Millisecond),
			db.MinIntervalMs*int64(time.Millisecond),
			db.MaxStorageTime*int64(time.Second),
			db.SecondaryCompressionName,
			config,
			db.TagCacheSlots,
			db.ctx,
			db.AsyncFlush,
			db.AsyncCleanup,
			time.Duration(db.CleanupIntervalSeconds)*time.Second,
			db.IngestConfig,
			db.QueryTimeout,
			db.MaxQueryPoints)
		if err != nil {
			return err
		}
		db.ssTables.Store(tableName, table)
	}
	return nil
}

func (db *DB) CreateTable(tableConfig TableInfo) error {
	for _, tableInfo := range db.tableInfos {
		if tableInfo.Name == tableConfig.Name {
			return ErrorTableExists
		}
	}
	if tableConfig.FloatPrecision == 0 {
		tableConfig.FloatPrecision = 4
	}
	config := WalConfig{
		CloseBuffer:        db.WalConfig.CloseBuffer,
		MaxFileNumber:      db.WalConfig.MaxFileNumber,
		MaxBufferBatchSize: db.WalConfig.MaxBufferBatchSize,
		MaxFileSize:        db.WalConfig.MaxFileSize,
	}
	if len(db.tableInfos) > 0 {
		config.MaxFileSize = db.WalConfig.MaxFileSize / int64(len(db.tableInfos))
		config.MaxBufferBatchSize = db.WalConfig.MaxBufferBatchSize / len(db.tableInfos)
	}
	db.tableInfos = append(db.tableInfos, tableConfig)
	table, err := mewSSTable(
		tableConfig,
		filepath.Join(db.Path, tableConfig.Name),
		db.MaxSegmentSize,
		db.MaxSegmentTimeInterval*int64(time.Second),
		db.ExpirationMinuteTime*int64(time.Minute),
		db.DedupWindowMs*int64(time.Millisecond),
		db.MinIntervalMs*int64(time.Millisecond),
		db.MaxStorageTime*int64(time.Second),
		db.SecondaryCompressionName, config,
		db.TagCacheSlots,
		db.ctx,
		db.AsyncFlush,
		db.AsyncCleanup,
		time.Duration(db.CleanupIntervalSeconds)*time.Second,
		db.IngestConfig,
		db.QueryTimeout,
		db.MaxQueryPoints)
	if err != nil {
		return err
	}
	db.ssTables.Store(tableConfig.Name, table)
	db.ssTables.Range(func(k string, v *ssTable) bool {
		v.walFile.updateWalConfig(config)
		return true
	})
	// Persist table metadata to disk.
	marshal, err := json.Marshal(&db.tableInfos)
	if err != nil {
		return err
	}
	create, err := os.Create(filepath.Join(db.Path, tableInfoFile))
	if err != nil {
		return err
	}
	defer create.Close()
	_, err = create.Write(marshal)
	if err != nil {
		return err
	}
	return nil
}

func (db *DB) Close() error {
	var err error
	db.ssTables.Range(func(key string, value *ssTable) bool {
		err = value.Close()
		if err != nil {
			return false
		}
		return true
	})
	if err != nil {
		return err
	}
	db.cancel()
	return nil
}

func (db *DB) getTable(tableName string) (*ssTable, error) {
	tableName = db.resolveTableName(tableName)
	if table, ok := db.tableCache.Lookup(tableName); ok {
		return table, nil
	}
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		if tableName == DefaultTableName {
			if err := db.ensureDefaultTable(); err != nil {
				return nil, err
			}
			table, _ = db.ssTables.Load(tableName)
		} else {
			return nil, ErrorTableNotExists
		}
	}
	db.tableCache.Store(tableName, table)
	return table, nil
}

// Write accepts a data point into the specified table's ingest buffer. A true
// result means accepted; tag mapping, dedup and WAL persistence happen on the
// ordered background worker. Queries and Close wait for prior accepted writes.
// An empty tableName writes to the default table, which is auto-created on first use.
func (db *DB) Write(tableName string, tag string, timestamp int64, value variant.Variant) (bool, error) {
	table, err := db.getTable(tableName)
	if err != nil {
		return false, err
	}
	return table.Write(tag, timestamp, value)
}

// WriteBatch appends multiple raw-tag points to the table's sharded ingest
// buffer. Tag mapping, sorting and WAL I/O are handled asynchronously. An empty
// tableName writes to the default table.
// The count is the accepted prefix, not a persisted-point count. A storage or
// close error can return a nonzero count when it interrupts a large batch.
func (db *DB) WriteBatch(tableName string, points []TagPoint) (int, error) {
	if len(points) == 0 {
		return 0, nil
	}
	table, err := db.getTable(tableName)
	if err != nil {
		return 0, err
	}
	return table.WriteBatch(points)
}

func (db *DB) Query(tableName string, tag string, startTime int64, endTime int64, windowSize int64, polymerization uint8, cond any) ([]Point, error) {
	tableName = db.resolveTableName(tableName)
	// Clamp query range to the expiration time window.
	if db.ExpirationMinuteTime != 0 {
		now := Now()
		startTime = max(startTime, now.Add(-time.Duration(db.ExpirationMinuteTime)*time.Minute).UnixNano())
		endTime = min(endTime, now.Add(time.Duration(db.ExpirationMinuteTime)*time.Minute).UnixNano())
	}
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, nil
	}
	// windowSize <= 0 means return all raw data without aggregation.
	if windowSize <= 0 {
		return table.Query(tag, startTime, endTime, cond)
	}
	return table.QueryWindow(tag, startTime, endTime, windowSize, polymerization, cond)
}

func (db *DB) QueryAll(tableName string, tag string, startTime int64, endTime int64, cond any) ([]Point, error) {
	tableName = db.resolveTableName(tableName)
	if db.ExpirationMinuteTime != 0 {
		now := Now()
		startTime = max(startTime, now.Add(-time.Duration(db.ExpirationMinuteTime)*time.Minute).UnixNano())
		endTime = min(endTime, now.Add(time.Duration(db.ExpirationMinuteTime)*time.Minute).UnixNano())
	}
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, nil
	}
	return table.Query(tag, startTime, endTime, cond)
}

// QueryIter streams query results for one tag in time order without
// materializing the full result set, so peak memory stays bounded by the
// largest single block plus the merge state instead of the whole result.
// The returned iterator must be closed by the caller (it holds the table's
// query lock). opts controls limit/offset; nil means unbounded. An empty
// tableName queries the default table.
func (db *DB) QueryIter(ctx context.Context, tableName string, tag string, startTime int64, endTime int64, cond any, opts *QueryOptions) (PointIter, error) {
	tableName = db.resolveTableName(tableName)
	if db.ExpirationMinuteTime != 0 {
		now := Now()
		startTime = max(startTime, now.Add(-time.Duration(db.ExpirationMinuteTime)*time.Minute).UnixNano())
		endTime = min(endTime, now.Add(time.Duration(db.ExpirationMinuteTime)*time.Minute).UnixNano())
	}
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, nil
	}
	return table.QueryIter(ctx, tag, startTime, endTime, cond, opts)
}

// QueryLatest returns the most recent data point for the specified tag.
// An empty tableName queries the default table.
func (db *DB) QueryLatest(tableName string, tag string) (*Point, error) {
	tableName = db.resolveTableName(tableName)
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, ErrorTableNotExists
	}
	return table.QueryLatest(tag)
}

// TableNames returns the names of all tables currently managed by the DB,
// in creation order. The default table is included once created.
func (db *DB) TableNames() []string {
	names := make([]string, 0, len(db.tableInfos))
	for i := range db.tableInfos {
		names = append(names, db.tableInfos[i].Name)
	}
	return names
}

// TableInfos returns a copy of the metadata for all tables.
func (db *DB) TableInfos() []TableInfo {
	out := make([]TableInfo, len(db.tableInfos))
	copy(out, db.tableInfos)
	return out
}
