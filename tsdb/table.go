package tsdb

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/variant"
)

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
	tableInfo TableInfo
	dirPath   string // Table directory path.
	*Meta
	segments               fileSegmentList
	columns                []*ssColumn
	maxSegmentSize         int64
	maxSegmentTimeInterval int64
	expirationMinuteTime   int64
	maxStorageTime         int64
	walFile                WalFile
	batcher                *tableBatcher
	locks                  tableLocks
	flushEpoch             uint64
	flushTouched           []*ssColumn

	// tagCacheSlots 是此表 Meta.tagCache 的槽数(2 的幂), 来自 Config.TagCacheSlots。
	tagCacheSlots int

	// Asynchronous processing (enabled via Config).
	asyncFlush      bool
	asyncCleanup    bool
	cleanupInterval time.Duration
	ctx             context.Context
	cancel          context.CancelFunc
	flushWg         sync.WaitGroup // tracks in-flight async flush goroutines
	cleanupDone     chan struct{}  // closed when the cleanup goroutine exits
	asyncErr        atomic.Value   // stores error from async flush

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
		tableInfo:              o.tableInfo,
		dirPath:                o.dirPath,
		columns:                make([]*ssColumn, 0),
		maxSegmentSize:         o.maxSegmentSize,
		expirationMinuteTime:   int64(o.expiration),
		maxSegmentTimeInterval: int64(o.maxSegmentTimeInterval),
		maxStorageTime:         int64(o.maxStorageTime),
		tagCacheSlots:          o.tagCacheSlots,
		asyncFlush:             o.asyncFlush,
		asyncCleanup:           o.asyncCleanup,
		cleanupInterval:        o.cleanupInterval,
		queryTimeout:           o.queryTimeout,
		maxQueryPoints:         o.maxQueryPoints,
	}
	s.ctx, s.cancel = context.WithCancel(o.parentCtx)
	// Cancel the derived context if construction fails so it is not leaked.
	success := false
	defer func() {
		if !success {
			s.cancel()
		}
	}()
	var err error
	err = s.BuildColumn()
	if err != nil {
		return nil, err
	}
	s.segments.readerCache = newReaderCache(defaultMaxOpenReaders)
	err = s.segments.BuildFragmentation(s.dirPath, CompressorByName(o.compressionName))
	if err != nil {
		return nil, err
	}
	s.walFile, err = NewWalFile(s.dirPath, int64(o.dedupWindow), int64(o.minInterval), o.wal)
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
	s.batcher = newTableBatcher(s, o.ingest)
	// Start the background cleanup loop when async cleanup is enabled.
	if s.asyncCleanup {
		s.cleanupDone = make(chan struct{})
		go s.runCleanupLoop()
	}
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
	if err := s.validateWrite(timestamp, value, Now().UnixNano()); err != nil {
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
	now := Now().UnixNano()
	for _, p := range points {
		if err := s.validateWrite(p.Timestamp, p.Value, now); err != nil {
			return 0, err
		}
	}
	return s.batcher.addBatch(points)
}

// validateWrite rejects empty values and timestamps too far ahead of now. The
// limit is the configured MaxStorageTime, zero meaning no limit.
func (s *ssTable) validateWrite(timestamp int64, value variant.Variant, now int64) error {
	if value.IsEmpty() {
		return ErrorValueIsEmpty
	}
	if s.maxStorageTime != 0 && now+s.maxStorageTime < timestamp {
		return ErrorTimeOut
	}
	return nil
}

// commitRawWriteBatch runs off the caller path. It resolves each distinct tag
// once, sorts only out-of-order tag buffers, persists any newly created tag
// codes to Meta, and only then appends the prepared tag runs to the WAL.
func (s *ssTable) commitRawWriteBatch(batch *frozenWriteBatch) (int, error) {
	runs, err := s.batcher.prepareRawWriteBatch(batch)
	if err != nil {
		return 0, err
	}
	// Durability ordering: codes created by prepareRawWriteBatch must be fsynced
	// before the WAL bytes that reference them reach the OS. Otherwise a crash
	// leaves WAL points whose codes Meta cannot resolve, breaking recovery. One
	// Meta fsync per batch; a no-op when the batch introduced no new tags.
	if err := s.Meta.FlushPending(); err != nil {
		return 0, err
	}
	results, err := s.walFile.WriteRuns(runs)
	if err == ErrorWALCacheFull {
		if flushErr := s.flushBlocking(); flushErr != nil {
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
		if err = s.maybeFlush(); err != nil {
			return results, err
		}
	}
	return results, nil
}

// BuildColumn loads the tag dictionary and creates the column shell for every
// tag it holds. Columns start without encoders; a shell is created for a tag
// only when the tag first appears, so a large dictionary costs one small
// object per tag rather than a full encoder.
func (s *ssTable) BuildColumn() error {
	s.locks.flush.Lock()
	defer s.locks.flush.Unlock()
	meta, err := NewMeta(s.dirPath, s.tagCacheSlots)
	if err != nil {
		return err
	}
	s.Meta = meta
	s.columns = make([]*ssColumn, s.MaxPointDict)
	s.Meta.Range(func(k string, u tagCode) bool {
		// tag 编码 1 起始（addTag 自增），columns 数组 0 起始（columns[tag-1]）。
		s.columns[u-1] = newSSColumn(u, &s.tableInfo, s.maxSegmentSize, s.maxSegmentTimeInterval)
		return true
	})
	return nil
}

// CreateColumn assigns the next tag code to tag and appends its column shell.
// It takes locks.flush because it extends the columns slice that a concurrent
// flush iterates, and refuses to exceed the table's tag limit.
func (s *ssTable) CreateColumn(tag string) (tagCode, error) {
	s.locks.flush.Lock()
	defer s.locks.flush.Unlock()

	// Double-check: another goroutine may have created this tag while we waited.
	if code, ok := s.Meta.Load(tag); ok {
		return code, nil
	}

	if s.MaxPointDict == maxColumnTag {
		return 0, ErrorPointQuantityExceedsLimit
	}

	code, err := s.Meta.addTag(tag)
	if err != nil {
		return 0, err
	}
	for i := tagCode(len(s.columns)); i < code; i++ {
		s.columns = append(s.columns, newSSColumn(i+1, &s.tableInfo, s.maxSegmentSize, s.maxSegmentTimeInterval))
	}
	return code, nil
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
	s.flushWg.Wait()
	if s.cleanupDone != nil {
		<-s.cleanupDone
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
	if s.segments.readerCache != nil {
		s.segments.readerCache.closeAll()
	}
	if s.walFile != nil {
		s.walFile.removeOrphanedFiles()
	}
	var metaErr error
	if s.Meta != nil {
		metaErr = s.Meta.Close()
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
	if v := s.asyncErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}
