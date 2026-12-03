package tsdb

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/mababaNiubi/variant"
)

// flusher encodes the complete WAL files of one table into segment blocks.
//
// It owns the flush scratch, the async-flush switch, its error slot and the
// WaitGroup that tracks in-flight async flush goroutines. The data it moves
// belongs to other components (WAL, segment list, tag registry, columns); it
// holds pointers to them and to the table's two locks, and nothing points back
// at the table.
type flusher struct {
	locks     *tableLocks
	wal       WalFile
	segments  *fileSegmentList
	tags      *tagRegistry
	retention *retention

	// async runs the encode step on a background goroutine that keeps the
	// flush lock for its whole drain loop.
	async bool
	wg    sync.WaitGroup // in-flight async flush goroutines

	// asyncErr is the last async flush error. The goroutine has no caller to
	// return it to, so Close and the next blocking flush surface it instead.
	asyncErr atomic.Value

	// epoch identifies the current flush. A column records the epoch it was
	// last touched in, so a flush knows which encoders hold data without
	// scanning every tag. Zero is reserved for "never touched".
	epoch   uint64
	touched []*ssColumn
}

// newFlusher wires the flush engine to the table's WAL, segments, tag registry
// and retention policy.
func newFlusher(locks *tableLocks, wal WalFile, segments *fileSegmentList, tags *tagRegistry, retention *retention, async bool) *flusher {
	return &flusher{
		locks:     locks,
		wal:       wal,
		segments:  segments,
		tags:      tags,
		retention: retention,
		async:     async,
	}
}

// flushEntry is one WAL record held in memory while an out-of-order flush is
// sorted. Ordered flushes stream straight into the encoders and never build it.
type flushEntry struct {
	tag       tagCode
	timestamp int64
	value     variant.Variant
}

// flushCache encodes the complete WAL files into segment blocks, in three
// phases under the table's query write lock: read (streaming, or read-then-sort
// when a file retained late data), encode into the per-tag columns, then
// publish (flush the remaining blocks, commit the segment transaction, truncate
// the consumed WAL). A failure before the commit rolls the transaction back and
// leaves the WAL in place, so the same records are retried; a read failure also
// truncates the WAL to the last record it could parse.
func (f *flusher) flushCache() error {
	// Hold locks.query for the entire flush so a concurrent query cannot open
	// a segment that is mid-transaction (TxActive). The reader's crash
	// recovery would truncate such a file, corrupting the flush.
	f.locks.query.Lock()
	defer f.locks.query.Unlock()

	// Flush already accepted WAL bytes before encoding complete files.
	if f.wal != nil {
		_ = f.wal.FlushPending()
	}

	completeCount, needsSort := f.wal.completeFileState()
	if completeCount == 0 {
		return nil
	}

	var entries []flushEntry
	lastReadFile := -1
	lastReadOffset := int64(0)
	repairReadError := func(consumed int, readErr error) error {
		truncateSize := int64(0)
		if lastReadFile == consumed {
			truncateSize = lastReadOffset
		}
		if err := f.wal.retainWalFilePrefix(consumed, truncateSize); err != nil {
			return err
		}
		return readErr
	}

	consumed := completeCount
	if needsSort {
		entries = make([]flushEntry, 0, 4096)
		var readErr error
		consumed, readErr = f.wal.forEachCompleteFile(completeCount, func(fileIndex int, tag tagCode, timestamp int64, value variant.Variant, offset int64) bool {
			entries = append(entries, flushEntry{tag: tag, timestamp: timestamp, value: value})
			lastReadFile = fileIndex
			lastReadOffset = offset
			return true
		})
		if readErr != nil {
			return repairReadError(consumed, readErr)
		}
		if len(entries) == 0 {
			f.wal.truncate(consumed)
			return nil
		}
		// Typed stable sort: no reflection, no per-call allocation. Stability keeps
		// equal-timestamp records in WAL order, so the last write still wins.
		slices.SortStableFunc(entries, func(a, b flushEntry) int {
			if a.tag != b.tag {
				return cmp.Compare(a.tag, b.tag)
			}
			return cmp.Compare(a.timestamp, b.timestamp)
		})
	}

	if err := f.segments.OpenTransaction(); err != nil {
		return err
	}

	f.epoch++
	if f.epoch == 0 {
		// Only reachable after 2^64 flushes. Keep zero reserved for columns that
		// have never participated in a flush.
		for _, column := range f.tags.columns {
			column.lastFlushEpoch = 0
		}
		f.epoch = 1
	}
	epoch := f.epoch
	f.touched = f.touched[:0]

	rollbackTransaction := func() error {
		for _, column := range f.touched {
			column.Reset()
		}
		return f.segments.RollbackLastCommitTransaction()
	}

	var processErr error
	processEntry := func(tag tagCode, timestamp int64, value variant.Variant) bool {
		if tag == 0 || int(tag) > len(f.tags.columns) {
			processErr = ErrorWALDataCorruption
			return false
		}
		column := f.tags.column(tag)
		if column.lastFlushEpoch != epoch {
			column.lastFlushEpoch = epoch
			f.touched = append(f.touched, column)
		}
		glowNot, err := column.Write(timestamp, value)
		if err != nil {
			processErr = err
			return false
		}
		if !glowNot {
			if _, err := column.glowWrite(f.segments); err != nil {
				processErr = err
				return false
			}
		}
		return true
	}

	if needsSort {
		for i := range entries {
			entry := &entries[i]
			if !processEntry(entry.tag, entry.timestamp, entry.value) {
				break
			}
		}
	} else {
		var readErr error
		consumed, readErr = f.wal.forEachCompleteFile(completeCount, func(fileIndex int, tag tagCode, timestamp int64, value variant.Variant, offset int64) bool {
			lastReadFile = fileIndex
			lastReadOffset = offset
			return processEntry(tag, timestamp, value)
		})
		if processErr != nil {
			_ = rollbackTransaction()
			return processErr
		}
		if readErr != nil {
			if err := rollbackTransaction(); err != nil {
				return err
			}
			return repairReadError(consumed, readErr)
		}
	}
	if processErr != nil {
		_ = rollbackTransaction()
		return processErr
	}
	if len(f.touched) == 0 {
		if err := rollbackTransaction(); err != nil {
			return err
		}
		f.wal.truncate(consumed)
		return nil
	}

	// Flush remaining encoder data to disk. A type-changed point rejected by
	// its encoder may still be pending in a column (it was saved instead of
	// buffered); encode it into the freshly reset encoders before the final
	// glowWrite, or truncating the WAL below would drop an accepted point.
	var err error
	for _, column := range f.touched {
		if pendingErr := column.FlushPending(); pendingErr != nil {
			err = pendingErr
			break
		}
	}
	if err == nil {
		for _, column := range f.touched {
			_, err = column.glowWrite(f.segments)
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		_ = rollbackTransaction()
		return err
	}
	// Commit the data segments and truncate the consumed WAL files.
	err = f.segments.CommitTransactionFileSegment()
	if err != nil {
		_ = rollbackTransaction()
		return err
	}
	// Truncate WAL after successful flush.
	f.wal.truncate(consumed)
	return nil
}

// flushAndCleanup encodes buffered WAL data to disk segments and, when cleanup
// is handled inline, evicts expired segments. It must be called while holding
// locks.flush.
func (f *flusher) flushAndCleanup() error {
	if err := f.flushCache(); err != nil {
		return err
	}
	// Inline cleanup only when the background cleanup loop is not running.
	f.retention.inlineSweep()
	return nil
}

// flushBlocking acquires locks.flush with a blocking lock and drains all
// complete WAL files. Used as backpressure when the WAL is full instead
// of returning ErrorWALCacheFull to the caller.
func (f *flusher) flushBlocking() error {
	// Surface any prior async flush error before waiting.
	if v := f.asyncErr.Load(); v != nil {
		return v.(error)
	}
	f.locks.flush.Lock()
	defer f.locks.flush.Unlock()
	for f.wal.NeedFlush() {
		if err := f.flushAndCleanup(); err != nil {
			return err
		}
	}
	return nil
}

// maybeFlush triggers a flush when the WAL cache exceeds the threshold. In
// async mode the encoding runs in a background goroutine; otherwise it runs
// inline, blocking the caller. At most one flush runs at a time per table:
// locks.flush serializes access, and the write path uses a non-blocking TryLock
// so concurrent writers skip when a flush is already in progress.
func (f *flusher) maybeFlush() error {
	if !f.wal.NeedFlush() {
		return nil
	}
	if !f.locks.flush.TryLock() {
		return nil
	}
	if f.async {
		// Re-check under lock: another goroutine may have flushed already.
		if f.wal.NeedFlush() {
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				defer f.locks.flush.Unlock()
				// Drain loop: keep flushing until the WAL is back to a single
				// file. Concurrent writes may add files between iterations, so
				// re-check NeedFlush after each successful flush.
				for {
					if err := f.flushAndCleanup(); err != nil {
						f.setAsyncErr(err)
						return
					}
					if !f.wal.NeedFlush() {
						return
					}
				}
			}()
		} else {
			f.locks.flush.Unlock()
		}
		return nil
	}
	// Synchronous path (default): flush inline.
	defer f.locks.flush.Unlock()
	if f.wal.NeedFlush() {
		return f.flushAndCleanup()
	}
	return nil
}

// setAsyncErr records a failure from the async flush goroutine. The error is
// surfaced to the next write that blocks on a full WAL and by Close, since the
// goroutine itself has no caller to return it to.
func (f *flusher) setAsyncErr(err error) {
	f.asyncErr.Store(err)
}
