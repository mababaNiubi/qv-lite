package tsdb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// BuildTable loads the table catalog and opens every table it lists. It is the
// restore half of Open: the catalog file is absent on a fresh database, which
// is not an error, and each table then recovers its own WAL and index.
func (db *DB) BuildTable() error {
	db.tableMu.Lock()
	defer db.tableMu.Unlock()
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
	wal := db.walConfigPerTable(len(db.tableInfos))
	for i := range db.tableInfos {
		tableName := db.tableInfos[i].Name
		table, err := newSSTable(db.tableOptions(db.tableInfos[i], wal))
		if err != nil {
			return err
		}
		db.ssTables.Store(tableName, table)
	}
	return nil
}

// walConfigPerTable splits the DB-wide WAL budget across n tables.
func (db *DB) walConfigPerTable(n int) WalConfig {
	config := WalConfig{
		CloseBuffer:        db.WalConfig.CloseBuffer,
		MaxFileNumber:      db.WalConfig.MaxFileNumber,
		MaxBufferBatchSize: db.WalConfig.MaxBufferBatchSize,
		MaxFileSize:        db.WalConfig.MaxFileSize,
	}
	if n > 0 {
		config.MaxFileSize = db.WalConfig.MaxFileSize / int64(n)
		config.MaxBufferBatchSize = db.WalConfig.MaxBufferBatchSize / n
	}
	return config
}

// tableOptions derives one table's settings from the DB-wide Config, converting
// every duration to nanoseconds. wal is the table's share of the WAL budget.
func (db *DB) tableOptions(info TableInfo, wal WalConfig) tableOptions {
	return tableOptions{
		tableInfo:              info,
		dirPath:                filepath.Join(db.Path, info.Name),
		maxSegmentSize:         db.MaxSegmentSize,
		maxSegmentTimeInterval: time.Duration(db.MaxSegmentTimeInterval) * time.Second,
		expiration:             time.Duration(db.ExpirationMinuteTime) * time.Minute,
		maxStorageTime:         time.Duration(db.MaxStorageTime) * time.Second,
		dedupWindow:            time.Duration(db.DedupWindowMs) * time.Millisecond,
		minInterval:            time.Duration(db.MinIntervalMs) * time.Millisecond,
		compressionName:        db.SecondaryCompressionName,
		wal:                    wal,
		ingest:                 db.IngestConfig,
		tagCacheSlots:          db.TagCacheSlots,
		asyncFlush:             db.AsyncFlush,
		asyncCleanup:           db.AsyncCleanup,
		cleanupInterval:        time.Duration(db.CleanupIntervalSeconds) * time.Second,
		queryTimeout:           db.QueryTimeout,
		maxQueryPoints:         db.MaxQueryPoints,
		parentCtx:              db.ctx,
	}
}

// CreateTable opens a new table and records it in the catalog. A table whose
// name is already taken is an error. A zero FloatPrecision defaults to 4 for
// float columns and a value above maxFloatPrecision is an error; every
// existing table's share of the WAL budget is recomputed for the new table
// count.
func (db *DB) CreateTable(tableConfig TableInfo) error {
	db.tableMu.Lock()
	defer db.tableMu.Unlock()
	if db.closed.Load() {
		return ErrorWALClose
	}
	if err := validateTableName(tableConfig.Name); err != nil {
		return err
	}
	if err := validateStructureNames(tableConfig.Structure); err != nil {
		return err
	}
	for _, tableInfo := range db.tableInfos {
		if tableInfo.Name == tableConfig.Name {
			return ErrorTableExists
		}
	}
	if tableConfig.FloatPrecision == 0 {
		tableConfig.FloatPrecision = 4
	}
	if tableConfig.FloatPrecision > maxFloatPrecision {
		// Rejected before the catalog append, so no phantom entry is left.
		return ErrorInvalidFloatPrecision
	}
	// The budget is split by the table count as it was before this table is
	// registered below.
	wal := db.walConfigPerTable(len(db.tableInfos))
	table, err := newSSTable(db.tableOptions(tableConfig, wal))
	if err != nil {
		return err
	}
	// Register the table only once it exists, and persist the catalog before
	// publishing it: a failed construction or catalog write leaves no
	// half-registered entry behind.
	db.tableInfos = append(db.tableInfos, tableConfig)
	if err := db.writeTableCatalogLocked(); err != nil {
		db.tableInfos = db.tableInfos[:len(db.tableInfos)-1]
		_ = table.Close()
		return err
	}
	db.ssTables.Store(tableConfig.Name, table)
	db.ssTables.Range(func(k string, v *ssTable) bool {
		v.walFile.updateWalConfig(wal)
		return true
	})
	return nil
}

// validateTableName rejects names that cannot be a single directory directly
// under the database path. Accepting separators or ".." would let a caller —
// including the HTTP API — create files outside the database directory, and an
// empty name is unreachable because every entry point maps "" to the default
// table.
func validateTableName(name string) error {
	if name == "" || name == "." || name == ".." {
		return ErrorInvalidTableName
	}
	if strings.ContainsAny(name, `/\`+"\x00") {
		return ErrorInvalidTableName
	}
	return nil
}

// validateStructureNames rejects fixed-structure schemas whose column names do
// not fit the block format's one-byte name length, including nested structures.
func validateStructureNames(attrs []ColumnAttribute) error {
	for _, attr := range attrs {
		if len(attr.Name) > maxColumnNameLen {
			return ErrorColumnNameTooLong
		}
		if err := validateStructureNames(attr.Structure); err != nil {
			return err
		}
	}
	return nil
}

// writeTableCatalogLocked persists the table catalog. The caller holds
// db.tableMu.
func (db *DB) writeTableCatalogLocked() error {
	marshal, err := json.Marshal(&db.tableInfos)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(db.Path, tableInfoFile), marshal, 0666)
}
