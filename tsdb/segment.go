package tsdb

import "os"

// FileSegment is one segment file: it is appended to through the flush
// transaction API and read through a per-query reader.
type FileSegment interface {
	FileWriter
	FileReader
	GetMinTms() int64
	// path is the segment file's location, used to evict its cached reader.
	path() string
	GetIndex() *FileIndex
	PersistIndex() error
	InspectBlockIndex(tableInfo *TableInfo) (map[tagCode]Point, error)
	Remove() error
	// newQueryReader returns a reader dedicated to one query. Its block-file
	// handle comes from the table's reader cache; its block buffer is its own.
	newQueryReader() *fileReader
	// rebind points a reader made by newQueryReader at this segment's file, so
	// one query reuses a single reader across its segments.
	rebind(r *fileReader)
}

// fileSegment is one segment file: a block-file reader/writer pair plus the
// block index and the start time that names the file.
type fileSegment struct {
	filePath string
	FileReader
	FileWriter
	compressor BlockCompressor
	timestamp  int64
	index      *FileIndex
	cache      *readerCache
	// indexMissing records that no .idx sidecar was found at open, so the
	// in-memory index is empty even though the file may hold blocks. Recovery
	// scans such segments once and adopts the rebuilt index; otherwise the next
	// flush would persist a partial index and hide the pre-crash blocks.
	indexMissing bool
}

// newFileSegment builds a segment over an existing file; the index is used as
// given and is never nil.
func newFileSegment(filePath string, tm int64, compressor BlockCompressor, index *FileIndex, cache *readerCache) *fileSegment {
	return &fileSegment{
		FileWriter: NewFileWriter(filePath, compressor),
		FileReader: NewFileReader(filePath, compressor, cache),
		filePath:   filePath,
		compressor: compressor,
		timestamp:  tm,
		index:      index,
		cache:      cache,
	}
}

// newQueryReader returns a reader for this segment that takes its handle from
// the shared cache.
func (w *fileSegment) newQueryReader() *fileReader {
	return newFileReader(w.filePath, w.compressor, w.cache)
}

// rebind points r at this segment's file without reopening the handle.
func (w *fileSegment) rebind(r *fileReader) {
	r.filePath = w.filePath
	r.compressor = w.compressor
}

// writeParts writes a logical block's header/length/value/time parts under one
// block-file lock when the embedded writer supports it, falling back to
// sequential writes for other FileWriter implementations.
func (w *fileSegment) writeParts(parts ...[]byte) (int, error) {
	if wp, ok := w.FileWriter.(interface{ writeParts(...[]byte) (int, error) }); ok {
		return wp.writeParts(parts...)
	}
	written := 0
	for _, p := range parts {
		n, err := w.FileWriter.Write(p)
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// Remove deletes the segment file and its index file.
func (w *fileSegment) Remove() error {
	err := w.Cleanup()
	if err != nil {
		return err
	}
	_ = os.Remove(indexFilePath(w.filePath))
	return os.Remove(w.filePath)
}

// GetMinTms returns the segment's start time, which is also its file name.
func (w *fileSegment) GetMinTms() int64 { return w.timestamp }

// path returns the segment file's path.
func (w *fileSegment) path() string { return w.filePath }

// GetIndex returns the segment's block index. It is never nil: the segment is
// created with an index, either loaded from the .idx file or freshly built, and
// flush-time appends stay safe because a flush holds the table's query write
// lock exclusively.
func (w *fileSegment) GetIndex() *FileIndex {
	return w.index
}

// PersistIndex writes the block index next to the segment; it is a no-op for an
// empty index.
func (w *fileSegment) PersistIndex() error {
	if w.index == nil || len(w.index.Blocks) == 0 {
		return nil
	}
	return writeIndexFile(indexFilePath(w.filePath), w.index)
}

// InspectBlockIndex rebuilds the index and each tag's last point by scanning
// the segment, then truncates a partially written tail. It is used when
// reopening a segment.
func (w *fileSegment) InspectBlockIndex(tableInfo *TableInfo) (map[tagCode]Point, error) {
	_ = w.OpenReader()
	idx := newFileIndex(5)
	lastPoints := make(map[tagCode]Point)
	for {
		lastOffset := w.GetReadEffectiveSize()
		head, compressedTimeData, compressedValueData, err := w.NextRead(func(header SegmentHeader) bool { return true }, tableInfo)
		if err != nil || head == nil {
			break
		}
		points, err := GetAllPointByBytes(tableInfo.Structure, compressedTimeData, compressedValueData)
		if err != nil {
			break
		}
		if len(points) > 0 {
			last := points[len(points)-1]
			if lp, ok := lastPoints[head.Attribute]; !ok || last.Tms > lp.Tms {
				lastPoints[head.Attribute] = last
			}
		}
		if len(idx.Blocks) == 0 || head.MinTime < idx.MinTime {
			idx.MinTime = head.MinTime
		}
		if len(idx.Blocks) == 0 || head.MaxTime > idx.MaxTime {
			idx.MaxTime = head.MaxTime
		}
		idx.appendBlock(BlockIndexEntry{
			Attribute: head.Attribute,
			MinTime:   head.MinTime,
			MaxTime:   head.MaxTime,
			Offset:    lastOffset,
			DataSize:  head.DataSize,
		})
	}
	effectiveSize := w.GetReadEffectiveSize()
	w.CloseReader()
	// Do not leave the recovery scan's handle pinned in the shared cache: it
	// would keep the file open (and undeletable on Windows) long after open.
	if w.cache != nil {
		w.cache.evict(w.filePath)
	}

	if effectiveSize > 0 {
		bf, err := OpenBlockFile(w.filePath, w.compressor, BlockSizeDef)
		if err != nil {
			return lastPoints, err
		}
		if effectiveSize < bf.Size() {
			if err := bf.Truncate(effectiveSize); err != nil {
				bf.Close()
				return lastPoints, err
			}
		}
		bf.Close()
	}
	if w.index == nil || len(w.index.Blocks) == 0 || len(idx.Blocks) > len(w.index.Blocks) {
		// The scan is authoritative: adopt it when there is no index, when the
		// sidecar was missing, or when a previously persisted sidecar covers
		// fewer blocks than the file actually holds.
		w.index = idx
		w.indexMissing = false
	}
	return lastPoints, nil
}
