package tsdb

import (
	"context"
	"time"

	"github.com/mababaNiubi/qv-lite/container"
	"github.com/mababaNiubi/variant"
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
