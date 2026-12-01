package tsdb

import (
	"sort"

	"github.com/mababaNiubi/variant"
)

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
func (s *ssTable) flushCache() error {
	// Hold locks.query for the entire flush so a concurrent query cannot open
	// a segment that is mid-transaction (TxActive). The reader's crash
	// recovery would truncate such a file, corrupting the flush.
	s.locks.query.Lock()
	defer s.locks.query.Unlock()

	// Flush already accepted WAL bytes before encoding complete files.
	if s.walFile != nil {
		_ = s.walFile.FlushPending()
	}

	completeCount, needsSort := s.walFile.completeFileState()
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
		if err := s.walFile.retainWalFilePrefix(consumed, truncateSize); err != nil {
			return err
		}
		return readErr
	}

	consumed := completeCount
	if needsSort {
		entries = make([]flushEntry, 0, 4096)
		var readErr error
		consumed, readErr = s.walFile.forEachCompleteFile(completeCount, func(fileIndex int, tag tagCode, timestamp int64, value variant.Variant, offset int64) bool {
			entries = append(entries, flushEntry{tag: tag, timestamp: timestamp, value: value})
			lastReadFile = fileIndex
			lastReadOffset = offset
			return true
		})
		if readErr != nil {
			return repairReadError(consumed, readErr)
		}
		if len(entries) == 0 {
			s.walFile.truncate(consumed)
			return nil
		}
		sort.SliceStable(entries, func(i, j int) bool {
			if entries[i].tag != entries[j].tag {
				return entries[i].tag < entries[j].tag
			}
			return entries[i].timestamp < entries[j].timestamp
		})
	}

	if err := s.segments.OpenTransaction(); err != nil {
		return err
	}

	s.flushEpoch++
	if s.flushEpoch == 0 {
		// Only reachable after 2^64 flushes. Keep zero reserved for columns that
		// have never participated in a flush.
		for _, column := range s.tags.columns {
			column.lastFlushEpoch = 0
		}
		s.flushEpoch = 1
	}
	epoch := s.flushEpoch
	s.flushTouched = s.flushTouched[:0]

	rollbackTransaction := func() error {
		for _, column := range s.flushTouched {
			column.Reset()
		}
		return s.segments.RollbackLastCommitTransaction()
	}

	var processErr error
	processEntry := func(tag tagCode, timestamp int64, value variant.Variant) bool {
		if tag == 0 || int(tag) > len(s.tags.columns) {
			processErr = ErrorWALDataCorruption
			return false
		}
		column := s.tags.column(tag)
		if column.lastFlushEpoch != epoch {
			column.lastFlushEpoch = epoch
			s.flushTouched = append(s.flushTouched, column)
		}
		glowNot, err := column.Write(timestamp, value)
		if err != nil {
			processErr = err
			return false
		}
		if !glowNot {
			if _, err := column.glowWrite(&s.segments); err != nil {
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
		consumed, readErr = s.walFile.forEachCompleteFile(completeCount, func(fileIndex int, tag tagCode, timestamp int64, value variant.Variant, offset int64) bool {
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
	if len(s.flushTouched) == 0 {
		if err := rollbackTransaction(); err != nil {
			return err
		}
		s.walFile.truncate(consumed)
		return nil
	}

	// Flush remaining encoder data to disk.
	var err error
	for _, column := range s.flushTouched {
		_, err = column.glowWrite(&s.segments)
		if err != nil {
			break
		}
	}
	if err != nil {
		_ = rollbackTransaction()
		return err
	}
	// Commit the data segments and truncate the consumed WAL files.
	err = s.segments.CommitTransactionFileSegment()
	if err != nil {
		_ = rollbackTransaction()
		return err
	}
	// Truncate WAL after successful flush.
	s.walFile.truncate(consumed)
	return nil
}

// flushAndCleanup encodes buffered WAL data to disk segments and, when cleanup
// is handled inline, evicts expired segments. It must be called while holding
// locks.flush.
func (s *ssTable) flushAndCleanup() error {
	if err := s.flushCache(); err != nil {
		return err
	}
	// Inline cleanup only when the background cleanup loop is not running.
	s.retention.inlineSweep()
	return nil
}

// flushBlocking acquires locks.flush with a blocking lock and drains all
// complete WAL files. Used as backpressure when the WAL is full instead
// of returning ErrorWALCacheFull to the caller.
func (s *ssTable) flushBlocking() error {
	// Surface any prior async flush error before waiting.
	if v := s.asyncErr.Load(); v != nil {
		return v.(error)
	}
	s.locks.flush.Lock()
	defer s.locks.flush.Unlock()
	for s.walFile.NeedFlush() {
		if err := s.flushAndCleanup(); err != nil {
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
func (s *ssTable) maybeFlush() error {
	if !s.walFile.NeedFlush() {
		return nil
	}
	if !s.locks.flush.TryLock() {
		return nil
	}
	if s.asyncFlush {
		// Re-check under lock: another goroutine may have flushed already.
		if s.walFile.NeedFlush() {
			s.flushWg.Add(1)
			go func() {
				defer s.flushWg.Done()
				defer s.locks.flush.Unlock()
				// Drain loop: keep flushing until the WAL is back to a single
				// file. Concurrent writes may add files between iterations, so
				// re-check NeedFlush after each successful flush.
				for {
					if err := s.flushAndCleanup(); err != nil {
						s.setAsyncErr(err)
						return
					}
					if !s.walFile.NeedFlush() {
						return
					}
				}
			}()
		} else {
			s.locks.flush.Unlock()
		}
		return nil
	}
	// Synchronous path (default): flush inline.
	defer s.locks.flush.Unlock()
	if s.walFile.NeedFlush() {
		return s.flushAndCleanup()
	}
	return nil
}

// setAsyncErr records a failure from the async flush goroutine. The error is
// surfaced to the next write that blocks on a full WAL and by Close, since the
// goroutine itself has no caller to return it to.
func (s *ssTable) setAsyncErr(err error) {
	s.asyncErr.Store(err)
}
