package tsdb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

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
