package tsdb

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/container"
	"github.com/mababaNiubi/variant"
)

// DefaultTableName is the table that Write, Query and the other entry points
// use when the caller passes an empty table name. It is created on first use.
const DefaultTableName = "default"

// DB is an open database: a directory of tables plus the configuration they
// were opened with. It is safe for concurrent use by multiple goroutines.
//
// A write is accepted into the target table's ingest buffer and becomes
// visible to queries after that table's visibility barrier (any query, and
// Close, wait for the writes accepted before them).
type DB struct {
	// tableMu serializes tableInfos and the catalog file. It is not held while
	// writing or querying a table.
	tableMu    sync.Mutex
	tableInfos []TableInfo
	Config
	ssTables container.SyncMap[string, *ssTable]
	// tableCache resolves recent (tableName → table) hits without touching
	// ssTables' map on every Write. Table mappings are permanent once created.
	tableCache container.StringKeyCache[*ssTable]
	ctx        context.Context
	cancel     context.CancelFunc
	// closed rejects writes and table creation once Close starts. Close sets it
	// before closing tables so no table can be created behind its back.
	closed atomic.Bool
}

// resolveTableName maps an empty name to the default table.
func (db *DB) resolveTableName(name string) string {
	if name == "" {
		return DefaultTableName
	}
	return name
}

// ensureDefaultTable creates the default table on first use, so callers never
// have to create it explicitly. Concurrent callers may race to create it; the
// loser sees ErrorTableExists and treats it as success.
func (db *DB) ensureDefaultTable() error {
	if _, ok := db.ssTables.Load(DefaultTableName); ok {
		return nil
	}
	err := db.CreateTable(TableInfo{
		ColumnAttribute: ColumnAttribute{
			Name: DefaultTableName,
			Type: ColumnTypeUnknown,
		},
	})
	if err == ErrorTableExists {
		return nil
	}
	return err
}

// Open creates or opens a database at config.Path. Zero-valued settings take
// their defaults; see Config. The tables recorded in table.json are reopened
// with it, each recovering its WAL and segment index.
//
// ctx bounds the lifetime of background work started by the database; closing
// the database cancels the derived context.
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

// Close flushes every table and releases its files. It stops at the first
// table that reports an error and does not close the remaining tables. Writes
// and table creation after Close return ErrorWALClose.
func (db *DB) Close() error {
	db.closed.Store(true)
	// Serialize with CreateTable: it checks closed under tableMu, so once this
	// lock is held no new table can be registered or stored after the range.
	db.tableMu.Lock()
	defer db.tableMu.Unlock()
	var err error
	db.ssTables.Range(func(key string, value *ssTable) bool {
		err = value.Close()
		return err == nil
	})
	if err != nil {
		return err
	}
	db.cancel()
	return nil
}

// getTable resolves a table name through the hot cache and the table map,
// creating the default table on demand. A named table that does not exist is
// an error, unlike the default table.
func (db *DB) getTable(tableName string) (*ssTable, error) {
	if db.closed.Load() {
		return nil, ErrorWALClose
	}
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

// Query returns the points of one tag in [startTime, endTime]. With
// windowSize <= 0 the raw points are returned; otherwise they are aggregated
// into windows of that many nanoseconds, using fusion (AvgFusion, MinFusion or
// MaxFusion). cond optionally filters points by value; nil means no filter.
//
// The range is clamped to the configured expiration window, and the result is
// bounded by Config.MaxQueryPoints. A table that does not exist yields no
// points rather than an error, so a query before the first write is not a
// failure.
func (db *DB) Query(tableName string, tag string, startTime int64, endTime int64, windowSize int64, fusion uint8, cond any) ([]Point, error) {
	tableName = db.resolveTableName(tableName)
	startTime, endTime = db.clampToExpiration(startTime, endTime)
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, nil
	}
	// windowSize <= 0 means return all raw data without aggregation.
	if windowSize <= 0 {
		return table.Query(tag, startTime, endTime, cond)
	}
	return table.QueryWindow(tag, startTime, endTime, windowSize, fusion, cond)
}

// QueryWindow returns the window aggregates of one tag in [startTime, endTime]
// with windows of windowSize nanoseconds, using fusion (AvgFusion, MinFusion or
// MaxFusion). It is Query with a positive windowSize plus explicit options:
// Limit and Offset count produced windows, not raw points, so a caller that
// needs the first N windows does not materialize the whole range. windowSize
// must be positive; use Query (or QueryAll) for raw points. The same expiration
// clamp and MaxQueryPoints bound as Query apply.
func (db *DB) QueryWindow(tableName string, tag string, startTime int64, endTime int64, windowSize int64, fusion uint8, cond any, opts *QueryOptions) ([]Point, error) {
	if windowSize <= 0 {
		return nil, ErrorInvalidWindowSize
	}
	tableName = db.resolveTableName(tableName)
	startTime, endTime = db.clampToExpiration(startTime, endTime)
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, nil
	}
	return table.queryWindow(tag, startTime, endTime, windowSize, fusion, cond, opts)
}

// QueryAll returns the raw points of one tag in [startTime, endTime] without
// aggregation. It is Query with windowSize zero; the same expiration clamp and
// MaxQueryPoints bound apply.
func (db *DB) QueryAll(tableName string, tag string, startTime int64, endTime int64, cond any) ([]Point, error) {
	tableName = db.resolveTableName(tableName)
	startTime, endTime = db.clampToExpiration(startTime, endTime)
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
	startTime, endTime = db.clampToExpiration(startTime, endTime)
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, nil
	}
	return table.QueryIter(ctx, tag, startTime, endTime, cond, opts)
}

// QueryLatest returns the most recent data point for the specified tag. Like
// the range queries it applies the configured expiration window: a point
// outside [now-window, now+window] is reported as absent instead of being
// returned forever from the WAL last-point index.
// An empty tableName queries the default table.
func (db *DB) QueryLatest(tableName string, tag string) (*Point, error) {
	tableName = db.resolveTableName(tableName)
	table, ok := db.ssTables.Load(tableName)
	if !ok {
		return nil, ErrorTableNotExists
	}
	point, err := table.QueryLatest(tag)
	if err != nil || point == nil {
		return point, err
	}
	start, end := db.clampToExpiration(point.Tms, point.Tms)
	if point.Tms < start || point.Tms > end {
		return nil, ErrorNoDataForTag
	}
	return point, nil
}

// clampToExpiration narrows a query range to the configured visibility window
// [now-window, now+window]. Retention evicts data older than the window, while
// future data beyond it is outside the documented window too; clamping both
// sides keeps Query, QueryAll, QueryIter and QueryLatest consistent. With no
// expiration configured the range is returned unchanged.
func (db *DB) clampToExpiration(startTime, endTime int64) (int64, int64) {
	if db.ExpirationMinuteTime == 0 {
		return startTime, endTime
	}
	now := Now()
	window := time.Duration(db.ExpirationMinuteTime) * time.Minute
	return max(startTime, now.Add(-window).UnixNano()), min(endTime, now.Add(window).UnixNano())
}

// TableNames returns the names of all tables currently managed by the DB,
// in creation order. The default table is included once created.
func (db *DB) TableNames() []string {
	db.tableMu.Lock()
	defer db.tableMu.Unlock()
	names := make([]string, 0, len(db.tableInfos))
	for i := range db.tableInfos {
		names = append(names, db.tableInfos[i].Name)
	}
	return names
}

// TableInfos returns a copy of the metadata for all tables.
func (db *DB) TableInfos() []TableInfo {
	db.tableMu.Lock()
	defer db.tableMu.Unlock()
	out := make([]TableInfo, len(db.tableInfos))
	copy(out, db.tableInfos)
	return out
}
