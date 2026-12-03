package tsdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// ─── Segment list (array-based, time-sorted) ────────────────────────

// fileSegmentList is a table's time-ordered segment files; the last one is the
// active write target. A flush transaction spans a contiguous suffix.
type fileSegmentList struct {
	// timeScratch is the simple8b workspace lent to every column encoder during
	// this table's serialized flush. flushCache runs under locks.flush, so there is
	// exactly one user at a time; encoders copy their output before returning.
	timeScratch                timePackScratch
	segments                   []FileSegment
	activeIdx                  int // Index of the latest (currently writing) segment, -1 if empty.
	openStartWriterSegmentIdx  int // Segment index at the start of the current transaction.
	tableFragmentationFilePath string
	compressor                 BlockCompressor
	readerCache                *readerCache
	mutex                      sync.RWMutex
}

// GetLastFragmentation returns the segment the flush writes to, or nil when the
// table has no segments yet.
func (s *fileSegmentList) GetLastFragmentation() FileSegment {
	if s.activeIdx < 0 || s.activeIdx >= len(s.segments) {
		return nil
	}
	return s.segments[s.activeIdx]
}

// InspectLastBlockIndex decodes the last segment to recover, per tag, the last
// point it holds. Open uses it to seed the WAL's last-point state after an
// abnormal shutdown, so deduplication and QueryLatest see the flushed tail.
func (s *fileSegmentList) InspectLastBlockIndex(tableInfo *TableInfo) (map[tagCode]Point, error) {
	f := s.GetLastFragmentation()
	if f == nil {
		return nil, nil
	}
	return f.InspectBlockIndex(tableInfo)
}

// PersistLastIndex writes the block index of the segment being written. The
// index is otherwise persisted on commit; this covers the segment written just
// before a Close.
func (s *fileSegmentList) PersistLastIndex() error {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	if s.activeIdx < 0 || s.activeIdx >= len(s.segments) {
		return nil
	}
	return s.segments[s.activeIdx].PersistIndex()
}

// OpenTransaction starts a flush transaction: it opens the current segment for
// writing, creating the table's first segment file if there is none. Every
// segment created from now until the commit or rollback belongs to the
// transaction.
func (s *fileSegmentList) OpenTransaction() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.activeIdx < 0 {
		f, timestamp, err := createTimestampFile(s.tableFragmentationFilePath, dataSuffix, Now().UnixNano())
		if err != nil {
			return err
		}
		f.Close()
		fs := newFileSegment(f.Name(), timestamp, s.compressor, newFileIndex(5), s.readerCache)
		s.segments = append(s.segments, fs)
		s.activeIdx = len(s.segments) - 1
	}
	s.openStartWriterSegmentIdx = s.activeIdx
	return s.segments[s.activeIdx].OpenWriter()
}

// CommitTransactionFileSegment commits every segment the transaction touched:
// each flushes its index and fsyncs, and the cached reader for the file is
// evicted because it holds older data. Errors of individual segments are
// joined so one failure does not hide another.
func (s *fileSegmentList) CommitTransactionFileSegment() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.openStartWriterSegmentIdx < 0 {
		return nil
	}
	var err error
	for i := s.openStartWriterSegmentIdx; i <= s.activeIdx && i < len(s.segments); i++ {
		if errC := s.segments[i].Commit(); errC != nil {
			err = errors.Join(err, errC)
		}
		// Evict cached reader for this segment — the file has new data.
		if s.readerCache != nil {
			s.readerCache.evict(s.segments[i].path())
		}
	}
	return err
}

// AddTransactionSegment rotates to a new segment file inside the current
// transaction, after cleaning up the writer of the current one. Its name is one
// nanosecond past the current segment so the list stays ordered even if the
// clock is frozen or moves backwards.
func (s *fileSegmentList) AddTransactionSegment() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.openStartWriterSegmentIdx < 0 {
		return ErrorNoTransaction
	}
	// Cleanup the current writer before switching to a new segment.
	if s.activeIdx >= 0 && s.activeIdx < len(s.segments) {
		if err := s.segments[s.activeIdx].Cleanup(); err != nil {
			return err
		}
	}
	minTimestamp := s.segments[s.activeIdx].GetMinTms() + 1
	f, timestamp, err := createTimestampFile(s.tableFragmentationFilePath, dataSuffix, minTimestamp)
	if err != nil {
		return err
	}
	f.Close()
	fs := newFileSegment(f.Name(), timestamp, s.compressor, newFileIndex(5), s.readerCache)
	s.segments = append(s.segments, fs)
	s.activeIdx = len(s.segments) - 1
	return fs.OpenWriter()
}

// RollbackLastCommitTransaction undoes the current transaction: the segment it
// started in is truncated back to its last commit point, and segments added by
// the transaction are removed. The WAL keeps its records, so the same data is
// encoded again by the next flush attempt.
func (s *fileSegmentList) RollbackLastCommitTransaction() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.openStartWriterSegmentIdx < 0 {
		return ErrorNoTransaction
	}
	var err error
	for i := s.openStartWriterSegmentIdx; i <= s.activeIdx && i < len(s.segments); i++ {
		if s.readerCache != nil {
			s.readerCache.evict(s.segments[i].path())
		}
		if i == s.openStartWriterSegmentIdx {
			if errC := s.segments[i].RollbackLastCommit(); errC != nil {
				err = errors.Join(err, errC)
			}
		} else {
			if errC := s.segments[i].Remove(); errC != nil {
				err = errors.Join(err, errC)
			}
		}
	}
	// Remove segments added during the transaction.
	if s.openStartWriterSegmentIdx+1 < len(s.segments) {
		s.segments = s.segments[:s.openStartWriterSegmentIdx+1]
		s.activeIdx = s.openStartWriterSegmentIdx
	}
	return err
}

// Range iterates over all segments in order (backward compatible).
func (s *fileSegmentList) Range(f func(FileSegment, FileSegment) bool) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	for i := 0; i < len(s.segments); i++ {
		var next FileSegment
		if i+1 < len(s.segments) {
			next = s.segments[i+1]
		}
		if !f(s.segments[i], next) {
			break
		}
	}
}

// RangeFromTime binary-searches for the starting segment, then iterates forward
// through segments whose time ranges overlap [startTime, endTime].
//
// A segment's block index is authoritative whenever it has blocks; MinTime == 0
// is a valid data range (epoch) rather than "unset", so the presence of blocks
// — not a zero timestamp — decides whether the index can prune. Segments are
// named by creation time, not by their data range, so a later segment can hold
// older (backfilled) points: a non-overlapping segment is skipped, never used
// to stop the scan.
func (s *fileSegmentList) RangeFromTime(startTime, endTime int64, f func(FileSegment) bool) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	n := len(s.segments)
	if n == 0 {
		return
	}
	first := sort.Search(n, func(i int) bool {
		idx := s.segments[i].GetIndex()
		if idx != nil && len(idx.Blocks) > 0 {
			return idx.MaxTime >= startTime
		}
		return true
	})
	if first > 0 {
		first--
	}
	for i := first; i < n; i++ {
		seg := s.segments[i]
		idx := seg.GetIndex()
		if idx != nil && len(idx.Blocks) > 0 {
			if idx.MaxTime < startTime {
				continue
			}
			if idx.MinTime > endTime {
				continue
			}
		} else if s.segments[i].GetMinTms() > endTime {
			// No block index (crash before the sidecar was written): the file
			// name is the creation time, not the data range. Skip rather than
			// stop, or a later segment holding backfilled data is lost.
			continue
		}
		if !f(seg) {
			break
		}
	}
}

// RebuildMissingIndexes scans every segment whose .idx sidecar was missing at
// open and adopts the rebuilt block index. A crash can leave committed blocks
// without a sidecar; without this rebuild the first flush after recovery would
// persist an index covering only its own new blocks, and later opens would
// treat the pre-crash blocks as nonexistent.
func (s *fileSegmentList) RebuildMissingIndexes(tableInfo *TableInfo) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var err error
	for _, seg := range s.segments {
		fs, ok := seg.(*fileSegment)
		if !ok || !fs.indexMissing {
			continue
		}
		if _, ierr := fs.InspectBlockIndex(tableInfo); ierr != nil {
			err = errors.Join(err, ierr)
		}
	}
	return err
}

// Remove deletes every segment that ends before timestamp, always keeping the
// newest segment. Segments are ordered by name, so the cut is found by scanning
// the neighbours' start times; the retained suffix is renumbered in place.
func (s *fileSegmentList) Remove(timestamp int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	n := len(s.segments)
	if n < 2 {
		return
	}
	cut := -1
	for i := 0; i < n-1; i++ {
		if s.segments[i].GetMinTms() <= timestamp && s.segments[i+1].GetMinTms() < timestamp {
			cut = i

		}
	}
	if cut < 0 {
		return
	}
	// Remove segments in the range [0, cut]. Drop any cached handle first: on
	// Windows an open reader keeps the file undeletable, and Remove's error is
	// deliberately ignored (best effort), which would leave the segment alive.
	for i := 0; i <= cut; i++ {
		if s.readerCache != nil {
			s.readerCache.evict(s.segments[i].path())
		}
		s.segments[i].Remove()
		// Drop the evicted segment: reslicing keeps the backing array, so
		// without this the removed FileSegment and its index stay reachable
		// until a later append happens to reuse the slot.
		s.segments[i] = nil
	}
	s.segments = s.segments[cut+1:]
	s.activeIdx -= cut + 1
	if s.activeIdx < 0 {
		s.activeIdx = -1
	}
	s.openStartWriterSegmentIdx -= cut + 1
	if s.openStartWriterSegmentIdx < 0 {
		s.openStartWriterSegmentIdx = -1
	}
}

// BuildFragmentation points the list at dirPath, creates it when missing, and
// loads the segments found there in time order.
func (s *fileSegmentList) BuildFragmentation(dirPath string, compressor BlockCompressor) error {
	s.compressor = compressor
	s.tableFragmentationFilePath = filepath.Join(dirPath, dataPath)
	s.activeIdx = -1
	s.openStartWriterSegmentIdx = -1
	// Every segment's readers lend block-file handles from this one cache.
	s.readerCache = newReaderCache(defaultMaxOpenReaders)
	if err := os.MkdirAll(s.tableFragmentationFilePath, os.ModePerm); err != nil {
		return err
	}
	entries, err := os.ReadDir(s.tableFragmentationFilePath)
	if err != nil {
		return err
	}
	timeSet := make(map[int64]bool)
	var timestamps []int64
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, dataSuffix) {
			ts, err := strconv.ParseInt(strings.TrimSuffix(name, dataSuffix), 10, 64)
			if err == nil {
				timeSet[ts] = true
				timestamps = append(timestamps, ts)
			}
		}
	}
	sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
	for _, ts := range timestamps {
		path := filepath.Join(s.tableFragmentationFilePath, fmt.Sprintf("%v%s", ts, dataSuffix))
		index := newFileIndex(5)
		missing := true
		if idx := readIndexFile(indexFilePath(path)); idx != nil {
			index = idx
			missing = false
		}
		fs := newFileSegment(path, ts, s.compressor, index, s.readerCache)
		fs.indexMissing = missing
		s.segments = append(s.segments, fs)
	}
	if len(s.segments) > 0 {
		s.activeIdx = len(s.segments) - 1
	}
	return nil
}

// Close releases the cached block-file handles. It runs when the table closes,
// after every writer has been cleaned up.
func (s *fileSegmentList) Close() {
	if s.readerCache != nil {
		s.readerCache.closeAll()
	}
}
