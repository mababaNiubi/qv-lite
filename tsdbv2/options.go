package tsdbv2

import "time"

// SyncLevel is the WAL durability level.
type SyncLevel uint8

const (
	SyncOff      SyncLevel = iota // no automatic fsync
	SyncBuffered                  // write() only: survives a process crash, not power loss
	Synced                        // group commit: fsync every SyncInterval
)

type Options struct {
	// WriteBufferBytes bounds reserved ingestion, WAL workspace and live
	// memtable bytes for a standalone float table. Zero uses the original
	// queue and seal limits. Catalogue, query results and QVP encoding
	// workspace are separate from this budget.
	WriteBufferBytes int64
	// WALBudgetBytes controls retained shared WAL bytes per named database.
	// Zero selects four normal WAL segments. Already accepted batches can
	// temporarily exceed this admission threshold.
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
	// IngestBlock is the target number of points per worker hand-off
	// (default 2048). A larger batch stays together. Queries wait for
	// previously accepted blocks to reach the WAL and become visible.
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
