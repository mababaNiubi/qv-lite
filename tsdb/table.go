package tsdb

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/mababaNiubi/variant"
)

// tagCode identifies a tag within one table. Codes are dense from 1, so a code
// indexes the table's column slice directly.
type tagCode uint32

// tableLocks are the two locks every component of a table shares. They live in
// one struct so the flusher, the retention sweeper and the tag registry can
// hold a pointer to the same pair instead of reaching back into the table.
//
// Lock order when both are held: flush, then query. Nothing takes flush while
// holding query.
type tableLocks struct {
	// flush serializes flushes, inline cleanup and column creation. The write
	// path only tries it, so a writer never waits for a flush.
	flush sync.Mutex
	// query is held for reading by every query and for writing by the flush
	// commit, so a query never observes a segment mid-transaction or a WAL
	// file being truncated.
	query sync.RWMutex
}

// ssTable is one open table. It owns the components that do the work and the
// locks they share, and orchestrates them: the write entry hands points to the
// ingest buffer, the worker commits them to the WAL, and queries read the
// segment files and the WAL tail under the query lock.
type ssTable struct {
	tableInfo      TableInfo
	tags           *tagRegistry
	segments       fileSegmentList
	maxStorageTime int64
	walFile        WalFile
	batcher        *tableBatcher
	flusher        *flusher
	retention      *retention
	locks          tableLocks
	// Lifetime: bounds the background work of the table and is the parent of
	// materialized queries' timeouts.
	ctx    context.Context
	cancel context.CancelFunc

	// Query guards (Config.QueryTimeout / Config.MaxQueryPoints).
	queryTimeout   time.Duration
	maxQueryPoints int64
}

// tableOptions carries everything one table takes from the DB-wide Config.
// DB.tableOptions does the unit conversions, so every duration below is
// already in nanoseconds.
type tableOptions struct {
	tableInfo TableInfo
	dirPath   string

	// Storage limits. maxSegmentSize is in bytes; the other three are
	// durations in nanoseconds, zero meaning "no limit".
	maxSegmentSize         int64
	maxSegmentTimeInterval time.Duration
	expiration             time.Duration
	maxStorageTime         time.Duration

	// WAL sampling policy in nanoseconds; zero disables each rule.
	dedupWindow time.Duration
	minInterval time.Duration

	compressionName string
	wal             WalConfig
	ingest          IngestConfig
	tagCacheSlots   int

	asyncFlush      bool
	asyncCleanup    bool
	cleanupInterval time.Duration

	queryTimeout   time.Duration
	maxQueryPoints int64

	parentCtx context.Context
}

// newSSTable opens one table: it builds the tag dictionary and column shells,
// registers the existing segment files, opens the WAL, recovers the last
// flushed point of each tag into the WAL's last-point state, and starts the
// ingest buffer. The cleanup goroutine starts only with asyncCleanup.
func newSSTable(o tableOptions) (*ssTable, error) {
	s := &ssTable{
		tableInfo:      o.tableInfo,
		maxStorageTime: int64(o.maxStorageTime),
		queryTimeout:   o.queryTimeout,
		maxQueryPoints: o.maxQueryPoints,
	}
	s.ctx, s.cancel = context.WithCancel(o.parentCtx)
	// Cancel the derived context if construction fails so it is not leaked.
	success := false
	defer func() {
		if !success {
			s.cancel()
		}
	}()
	// The schema lives in the table; the registry and every column share its address.
	s.tags = newTagRegistry(&s.tableInfo, &s.locks.flush, o.maxSegmentSize, int64(o.maxSegmentTimeInterval))
	err := s.tags.build(o.dirPath, o.tagCacheSlots)
	if err != nil {
		return nil, err
	}
	err = s.segments.BuildFragmentation(o.dirPath, CompressorByName(o.compressionName))
	if err != nil {
		return nil, err
	}
	// A crash can leave committed blocks whose .idx sidecar was never written.
	// Rebuild those indexes before the first flush, or the sidecar persisted by
	// that flush would cover only the new blocks and hide the older data.
	if err := s.segments.RebuildMissingIndexes(&s.tableInfo); err != nil {
		return nil, err
	}
	s.walFile, err = NewWalFile(o.dirPath, int64(o.dedupWindow), int64(o.minInterval), o.wal)
	if err != nil {
		return nil, err
	}
	// Handle file corruption caused by an abnormal interruption during writes.
	lastPoints, err := s.segments.InspectLastBlockIndex(&s.tableInfo)
	if err != nil {
		return nil, err
	}
	for k, lp := range lastPoints {
		s.walFile.SetLastPoint(k, lp.Tms, lp.V)
	}
	s.retention = newRetention(&s.locks, &s.segments, int64(o.expiration), o.asyncCleanup, o.cleanupInterval)
	// The flusher is wired before the ingest buffer starts its worker, which may
	// ask it to flush as soon as the first batch commits.
	s.flusher = newFlusher(&s.locks, s.walFile, &s.segments, s.tags, s.retention, o.asyncFlush)
	s.batcher = newTableBatcher(s, o.tagCacheSlots, o.ingest)
	// Start the background cleanup loop when async cleanup is enabled.
	s.retention.start(s.ctx.Done())
	success = true
	return s, nil
}

// Write validates one point and appends it to the table's ingest buffer. A
// true result means accepted, not persisted: tag resolution and WAL I/O happen
// on the ordered worker, and queries or Close establish the barrier.
func (s *ssTable) Write(tag string, timestamp int64, value variant.Variant) (bool, error) {
	if s.walFile == nil || s.batcher == nil {
		return false, ErrorWALCacheIsNil
	}
	if len(tag) > maxTagLen {
		return false, ErrorTagTooLong
	}
	// Now() is only needed for the MaxStorageTime check; on the default
	// configuration (no limit) this avoids a clock read per point.
	var now int64
	if s.maxStorageTime != 0 {
		now = Now().UnixNano()
	}
	if err := s.validateWrite(timestamp, value, now); err != nil {
		return false, err
	}
	if err := s.batcher.add(tag, timestamp, value); err != nil {
		return false, err
	}
	return true, nil
}

// WriteBatch validates and appends multiple raw-tag points to the sharded
// table buffer. Tag resolution and WAL I/O happen on the background worker.
// The returned count is the accepted prefix, including when an asynchronous
// failure interrupts a large batch. It does not promise WAL persistence.
func (s *ssTable) WriteBatch(points []TagPoint) (int, error) {
	if s.walFile == nil || s.batcher == nil {
		return 0, ErrorWALCacheIsNil
	}
	var now int64
	if s.maxStorageTime != 0 {
		now = Now().UnixNano()
	}
	for _, p := range points {
		if len(p.Tag) > maxTagLen {
			return 0, ErrorTagTooLong
		}
		if err := s.validateWrite(p.Timestamp, p.Value, now); err != nil {
			return 0, err
		}
	}
	return s.batcher.addBatch(points)
}

// validateWrite rejects empty values, values the table's encoders cannot
// represent, and timestamps too far ahead of now. The limit is the configured
// MaxStorageTime, zero meaning no limit.
func (s *ssTable) validateWrite(timestamp int64, value variant.Variant, now int64) error {
	if value.IsEmpty() {
		return ErrorValueIsEmpty
	}
	if s.maxStorageTime != 0 && now+s.maxStorageTime < timestamp {
		return ErrorTimeOut
	}
	return validateValueType(s.tableInfo.Type, value)
}

// validateValueType rejects a value before it enters the WAL when the table's
// encoders would fail on it. The fixed-type encoders record a sticky error and
// keep reporting success, so such a value is only discovered at segment encode
// time; by then the WAL record is durable and every later flush of the table
// fails, permanently disabling writes to every tag of that table.
//
// The checks mirror the encoders' own conversion rules rather than restricting
// a column to one Go type: integer tables still accept numeric strings and
// floats (the integer encoder converts them), but reject a non-numeric string.
func validateValueType(columnType ColumnType, value variant.Variant) error {
	if err := validateValueTree(value); err != nil {
		return err
	}
	switch columnType {
	case ColumnTypeFloat:
		f, err := value.AsFloat64()
		if err != nil {
			return ErrorValueTypeMismatch
		}
		// A numeric string ("NaN", "Inf") converts successfully but the float
		// encoder still cannot represent it.
		if math.IsNaN(f) {
			return ErrorUnsupportedNaN
		}
		if math.IsInf(f, 0) {
			return ErrorUnsupportedInf
		}
	case ColumnTypeInt:
		if f, ferr := value.AsFloat64(); ferr == nil && (math.IsNaN(f) || math.IsInf(f, 0)) {
			if math.IsNaN(f) {
				return ErrorUnsupportedNaN
			}
			return ErrorUnsupportedInf
		}
		if _, err := value.AsInt64(); err != nil {
			return ErrorValueTypeMismatch
		}
	case ColumnTypeBool:
		if _, err := value.AsBool(); err != nil {
			return ErrorValueTypeMismatch
		}
	}
	return nil
}

// validateValueTree rejects values that no encoder can represent: NaN/±Inf
// anywhere, and map keys longer than the one-byte name length used by the
// adaptive/structure block format. Neither the float encoder nor JSON query
// output can represent non-finite floats, and the adaptive encoder fails its
// whole flush on an over-long column name; both would otherwise poison the
// table long after the write was accepted.
func validateValueTree(value variant.Variant) error {
	switch value.Type() {
	case variant.TypeFloat64:
		f, err := value.AsFloat64()
		if err != nil {
			return nil // the column-type check reports this value
		}
		if math.IsNaN(f) {
			return ErrorUnsupportedNaN
		}
		if math.IsInf(f, 0) {
			return ErrorUnsupportedInf
		}
	case variant.TypeMap, variant.TypeList:
		var err error
		value.Range(func(key string, v variant.Variant) bool {
			if len(key) > maxColumnNameLen {
				err = ErrorColumnNameTooLong
				return false
			}
			err = validateValueTree(v)
			return err == nil
		})
		return err
	}
	return nil
}

// commit persists one frozen ingest batch. It runs on the ingest worker, off
// the caller's path: the batch's runs are prepared (each distinct tag resolved
// once, out-of-order tag buffers sorted), any newly created tag codes are made
// durable in Meta, and only then are the runs appended to the WAL.
func (s *ssTable) commit(batch *frozenWriteBatch) (int, error) {
	runs, err := s.batcher.prepareRawWriteBatch(batch)
	if err != nil {
		return 0, err
	}
	// Durability ordering: codes created by prepareRawWriteBatch must be fsynced
	// before the WAL bytes that reference them reach the OS. Otherwise a crash
	// leaves WAL points whose codes Meta cannot resolve, breaking recovery. One
	// Meta fsync per batch; a no-op when the batch introduced no new tags.
	if err := s.tags.FlushPending(); err != nil {
		return 0, err
	}
	results, err := s.walFile.WriteRuns(runs)
	if err == ErrorWALCacheFull {
		if flushErr := s.flusher.flushBlocking(); flushErr != nil {
			return results, flushErr
		}
		results, err = s.walFile.WriteRuns(runs)
	}
	if err != nil {
		return results, err
	}
	// 查询可见性屏障只保证 WAL 可见；段编码留给后续写入批或定时触发，
	// 避免轮询型查询把写管线拖入"每次查询刷一段"的放大路径。
	if !batch.visibilityOnly && s.walFile.NeedFlush() {
		if err = s.flusher.maybeFlush(); err != nil {
			return results, err
		}
	}
	return results, nil
}

// resolveTag returns the code of tag, creating its column on first sight; see
// tagRegistry.resolve. Part of commitSink.
func (s *ssTable) resolveTag(tag string, hash uint64) (tagCode, error) {
	return s.tags.resolve(tag, hash)
}

// warmEncoder allocates the encoders of the column for code. The ingest worker
// calls it once a series has proven dense enough to be worth warming. Part of
// commitSink.
func (s *ssTable) warmEncoder(code tagCode) {
	s.tags.column(code).ensureCompressors()
}

// Close stops the table: it commits every accepted point, stops the background
// goroutines, closes the WAL, persists the segment indexes, and closes the tag
// dictionary. The order matters: the ingest buffer commits into the WAL, so it
// must finish before the WAL is closed, and no async flush may be running while
// a segment is being closed.
func (s *ssTable) Close() error {
	// Stop accepting new points and commit both active and queued MemTable
	// batches before shutting down WAL/segment workers.
	var batchErr error
	if s.batcher != nil {
		batchErr = s.batcher.Close()
	}
	// Stop background goroutines and wait for any in-flight async flush so that
	// files are not closed mid-transaction.
	if s.cancel != nil {
		s.cancel()
	}
	if s.flusher != nil {
		s.flusher.wg.Wait()
	}
	if s.retention != nil {
		s.retention.wait()
	}
	// Close the WAL after the table batcher has committed every accepted point.
	var closeErr error
	if s.walFile != nil {
		closeErr = s.walFile.Close()
	}
	// Persist block-level indexes for all segments (including the last one).
	s.segments.Range(func(fs, _ FileSegment) bool {
		_ = fs.PersistIndex()
		_ = fs.Cleanup()
		return true
	})
	s.segments.Close()
	if s.walFile != nil {
		s.walFile.removeOrphanedFiles()
	}
	var metaErr error
	if s.tags.Meta != nil {
		metaErr = s.tags.Meta.Close()
	}
	if closeErr != nil {
		return closeErr
	}
	if batchErr != nil {
		return batchErr
	}
	if metaErr != nil {
		return metaErr
	}
	// Surface the last asynchronous flush error, if any.
	if v := s.flusher.asyncErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}
