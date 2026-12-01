package tsdb

import (
	"os"
	"sync"
)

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
	newQueryReader() FileReader
	// rebind points a reader made by newQueryReader at this segment's file, so
	// one query reuses a single reader across its segments.
	rebind(r FileReader)
}

type fileSegment struct {
	filePath string
	FileReader
	FileWriter
	compressor BlockCompressor
	timestamp  int64
	index      *FileIndex
	indexOnce  sync.Once // guards lazy index load against concurrent queries
	cache      *readerCache
}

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

func (w *fileSegment) newQueryReader() FileReader {
	return NewFileReader(w.filePath, w.compressor, w.cache)
}

func (w *fileSegment) rebind(r FileReader) {
	fr := r.(*fileReader)
	fr.filePath = w.filePath
	fr.compressor = w.compressor
}
func (w *fileSegment) Remove() error {
	err := w.Cleanup()
	if err != nil {
		return err
	}
	_ = os.Remove(indexFilePath(w.filePath))
	return os.Remove(w.filePath)
}

func (w *fileSegment) GetMinTms() int64 { return w.timestamp }

func (w *fileSegment) path() string { return w.filePath }

// GetIndex returns the index, building it from the file if not already loaded.
// The lazy load is guarded by sync.Once so concurrent queries cannot race on
// the index field; flush-time appends stay safe because flush holds the table
// query write lock exclusively.
func (w *fileSegment) GetIndex() *FileIndex {
	if w.index != nil {
		return w.index
	}
	w.indexOnce.Do(func() {
		// Try loading from the .idx file first.
		if idx := readIndexFile(indexFilePath(w.filePath)); idx != nil {
			w.index = idx
		}
	})
	return w.index
}

func (w *fileSegment) PersistIndex() error {
	if w.index == nil || len(w.index.Blocks) == 0 {
		return nil
	}
	return writeIndexFile(indexFilePath(w.filePath), w.index)
}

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
		if idx.MinTime == 0 || head.MinTime < idx.MinTime {
			idx.MinTime = head.MinTime
		}
		if head.MaxTime > idx.MaxTime {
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
	if w.index == nil {
		w.index = idx
	}
	return lastPoints, nil
}
