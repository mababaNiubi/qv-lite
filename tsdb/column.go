package tsdb

import (
	"encoding/binary"
	"hash/crc32"
	"sync"

	"github.com/mababaNiubi/variant"
)

// columnEncoderInitCap keeps the per-series cold footprint small. A column's
// buffers grow geometrically and are retained across Reset, so dense series pay
// the growth cost only during warm-up while sparse high-cardinality tables do
// not reserve a batch-sized capacity for every tag up front.
const columnEncoderInitCap = 32

// maxColumnNameLen is the longest column name the block format can store: the
// adaptive and structure encoders prefix every column name with one length byte.
const maxColumnNameLen = 255

// newSSColumn creates the shell for one tag. Encoders are not allocated here;
// ensureCompressors does that on the tag's first flush. A nil tableInfo means
// an adaptive schema, and a zero maxSize means the default segment limit.
func newSSColumn(index tagCode, tableInfo *TableInfo, maxSize int64, maxSegmentTimeInterval int64) *ssColumn {
	if tableInfo == nil {
		tableInfo = &TableInfo{
			ColumnAttribute: ColumnAttribute{
				Type:      ColumnTypeUnknown,
				Structure: make([]ColumnAttribute, 0),
			},
		}
	}
	if maxSize == 0 {
		maxSize = maxSegmentSize
	}
	// maxSegmentTimeInterval is already expressed in nanoseconds by DB.Open.
	// Keep zero as "unlimited"; silently replacing it with a duration here both
	// violated the public Config contract and previously mixed seconds with
	// nanoseconds.
	sc := &ssColumn{
		index:                  index,
		tableInfo:              tableInfo,
		maxSegmentSize:         maxSize,
		maxSegmentTimeInterval: maxSegmentTimeInterval,
	}
	return sc
}

// ensureCompressors lazily creates the comparatively heavy per-tag encoder
// state. A newly discovered tag is durable in Meta and may remain only in the
// active WAL for a long time; allocating encoders before its first segment
// flush makes sparse high-cardinality workloads retain memory they never use.
func (s *ssColumn) ensureCompressors() {
	s.encoderOnce.Do(func() {
		// The time encoder is created without its simple8b workspace; it is
		// allocated on the first block that actually needs packed deltas.
		s.tmsCompressor = newColumnTimeEncoder(columnEncoderInitCap)
		tableInfo := s.tableInfo
		switch tableInfo.Type {
		case ColumnTypeUnknown:
			s.valueCompressor = NewAdaptColumnEncoder(tableInfo.FloatPrecision, columnEncoderInitCap)
		case ColumnTypeBool:
			s.valueCompressor = NewBooleanEncoder(columnEncoderInitCap)
		case ColumnTypeFloat:
			s.valueCompressor = NewFloatEncoder(tableInfo.FloatPrecision, columnEncoderInitCap)
		case ColumnTypeInt:
			s.valueCompressor = NewIntegerEncoder(columnEncoderInitCap)
		case ColumnTypeString:
			s.valueCompressor = NewStringEncoder(columnEncoderInitCap)
		case ColumnTypeStructure:
			s.valueCompressor = NewColumnEncoder(tableInfo.Structure, columnEncoderInitCap)
		default:
			s.valueCompressor = &JsonEncoder{}
		}
	})
}

// ssColumn is the write-side state of one tag: the encoder pair that turns its
// points into blocks, and the block framing that decides when a block is full.
// A column only ever has one writer at a time (the table's serialized flush),
// so its fields need no lock of their own.
type ssColumn struct {
	index                  tagCode
	tableInfo              *TableInfo
	maxTms                 int64
	valueCompressor        Encoder
	tmsCompressor          *TimeEncoder
	maxSegmentSize         int64
	maxSegmentTimeInterval int64
	lastFlushEpoch         uint64
	encoderOnce            sync.Once
	writeInitialized       bool

	// preTms/preVariant save a (timestamp, value) pair rejected by the value
	// encoder due to a type change. They are flushed on the next Write call
	// after the caller restructures (glow), or by FlushPending at the end of a
	// flush, preventing both time and value loss. hasPending is explicit
	// because timestamp 0 is a valid point and cannot double as "empty".
	preTms     int64
	preVariant variant.Variant
	hasPending bool
}

// Write adds one point to the column's encoders. It returns true when the
// point was buffered and false when the caller must emit a block first (glow):
// either the value encoder rejected the value because its type changed, or the
// block reached a size limit. Rejecting before buffering is what keeps a block
// internally homogeneous.
func (s *ssColumn) Write(timestamp int64, value variant.Variant) (bool, error) {
	// Segment flushes are serialized per table. Keep the sync.Once for the
	// concurrent WAL-worker warm-up, but pay its atomic fast path only on this
	// column's first actual segment write instead of once per point.
	if !s.writeInitialized {
		s.ensureCompressors()
		s.writeInitialized = true
	}
	// Flush a previously rejected (timestamp, value) pair first.
	if s.hasPending {
		prevTs := s.preTms
		prevVal := s.preVariant
		s.hasPending = false
		s.preVariant = variant.NewEmpty()

		s.maxTms = prevTs
		s.tmsCompressor.Write(prevTs)
		if !s.valueCompressor.Write(prevVal) {
			// Still incompatible — re-save and let the caller glow again.
			s.preTms = prevTs
			s.preVariant = prevVal
			s.hasPending = true
			return false, nil
		}
	}

	ok := s.valueCompressor.Write(value)
	if !ok {
		// Value rejected due to type change; save both time and value
		// so the caller can flush the current segment and retry.
		s.preTms = timestamp
		s.preVariant = value
		s.hasPending = true
		return false, nil
	}
	s.maxTms = timestamp
	s.tmsCompressor.Write(timestamp)
	return true, nil
}

// FlushPending encodes a rejected (timestamp, value) pair left over at the end
// of a flush. The preceding glowWrite reset the encoders, so the value is now
// the first value of a fresh block. Without this, the pair stays only in
// memory while the flush truncates the WAL record that carried it, silently
// losing an accepted point. The caller must glowWrite the column afterwards.
func (s *ssColumn) FlushPending() error {
	if !s.hasPending || s.tmsCompressor == nil || s.valueCompressor == nil {
		return nil
	}
	ts := s.preTms
	val := s.preVariant
	// Value first: a rejected value leaves both encoders untouched, so the
	// error can be reported without desynchronising the two streams.
	if !s.valueCompressor.Write(val) {
		return ErrorValueTypeMismatch
	}
	s.hasPending = false
	s.preTms = 0
	s.preVariant = variant.NewEmpty()
	s.maxTms = ts
	s.tmsCompressor.Write(ts)
	return nil
}

// glowWrite flushes buffered data to disk without committing the segment.
func (s *ssColumn) glowWrite(fileSegments *fileSegmentList) (bool, error) {
	if fileSegments == nil || s.tmsCompressor == nil || s.valueCompressor == nil || s.tmsCompressor.Length() == 0 {
		return false, nil
	}
	w := fileSegments.GetLastFragmentation()
	if w == nil {
		return false, nil
	}
	maxTms := s.maxTms
	s.maxTms = 0
	// If data exceeds the limit, flush the segment to disk.
	// Compress data.
	// 时间编码借用表级刷段路径的共享 simple8b 工作区：列本身不保留编码器，
	// 输出已复制进列自己的 bytes 切片，下一 tag 复用工作区不会影响本列结果。
	compressedTimeData, err := s.tmsCompressor.bytesWithScratch(&fileSegments.timeScratch)
	if err != nil || len(compressedTimeData) <= 1 {
		return false, err
	}
	compressedValueData, err := s.valueCompressor.Bytes()
	if err != nil || len(compressedValueData) <= 1 {
		return false, err
	}
	minTime := s.tmsCompressor.GetMinTime()
	header := &SegmentHeader{
		MinTime:   minTime,
		MaxTime:   maxTms,
		Attribute: s.index,
		DataSize:  int64(len(compressedValueData) + len(compressedTimeData)),
		Crc:       crc32.ChecksumIEEE(compressedValueData),
	}

	// Build the complete data block. The header/length/value/time parts are
	// written under one block-file lock; the fallback path issues the same
	// writes sequentially for FileWriter implementations without the batch
	// method.
	blockOffset := w.Size()
	var lenBuf [8]byte
	var headerBuf [segmentHeaderRawSize]byte
	var parts [4][]byte
	nParts := 0
	if s.tableInfo.Type != ColumnTypeStructure {
		header.DataSize += 8
		headerBuf = encodeSegmentHeader(header)
		parts[nParts] = headerBuf[:]
		nParts++
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(compressedValueData)))
		parts[nParts] = lenBuf[:]
		nParts++
	} else {
		headerBuf = encodeSegmentHeader(header)
		parts[nParts] = headerBuf[:]
		nParts++
	}
	parts[nParts] = compressedValueData
	nParts++
	parts[nParts] = compressedTimeData
	nParts++
	if wp, ok := w.(interface{ writeParts(...[]byte) (int, error) }); ok {
		_, err = wp.writeParts(parts[:nParts]...)
	} else {
		for _, part := range parts[:nParts] {
			if _, err = w.Write(part); err != nil {
				break
			}
		}
	}
	if err != nil {
		return false, err
	}
	fileIndex := w.GetIndex()
	beyondSegmentTime := false
	if fileIndex != nil {
		// The block list, not MinTime == 0, marks the first block: epoch 0 is a
		// valid data timestamp and must not be mistaken for "unset".
		firstBlock := len(fileIndex.Blocks) == 0
		if firstBlock || minTime < fileIndex.MinTime {
			fileIndex.MinTime = minTime
		}
		if firstBlock || maxTms > fileIndex.MaxTime {
			fileIndex.MaxTime = maxTms
		}
		fileIndex.appendBlock(BlockIndexEntry{
			Attribute: s.index,
			MinTime:   minTime,
			MaxTime:   maxTms,
			Offset:    blockOffset,
			DataSize:  header.DataSize,
		})
		beyondSegmentTime = segmentTimeExceeded(fileIndex.MinTime, fileIndex.MaxTime, s.maxSegmentTimeInterval)
	} else {
		beyondSegmentTime = segmentTimeExceeded(w.GetMinTms(), maxTms, s.maxSegmentTimeInterval)
	}

	s.tmsCompressor.Reset()
	s.valueCompressor.Reset()
	if w.PhysicalSize() >= s.maxSegmentSize || beyondSegmentTime {
		_ = fileSegments.PersistLastIndex()
		return true, fileSegments.AddTransactionSegment()
	}
	return false, nil
}

// segmentTimeExceeded reports whether [minTime, maxTime] has reached the
// configured segment span. interval <= 0 disables time-based rotation. The
// subtraction is only evaluated for an ordered range, avoiding signed overflow
// for malformed/reversed timestamps.
func segmentTimeExceeded(minTime, maxTime, interval int64) bool {
	return interval > 0 && maxTime >= minTime && uint64(maxTime)-uint64(minTime) >= uint64(interval)
}

// Reset drops the encoder buffers after a rolled-back flush, so the WAL entries
// that were fed to this column are encoded again by the next attempt.
func (s *ssColumn) Reset() {
	if s.tmsCompressor == nil || s.valueCompressor == nil || s.tmsCompressor.Length() == 0 {
		return
	}
	s.preTms = 0
	s.preVariant = variant.NewEmpty()
	s.hasPending = false
	s.tmsCompressor.Reset()
	s.valueCompressor.Reset()
}
