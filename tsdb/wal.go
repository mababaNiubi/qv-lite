package tsdb

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/mababaNiubi/variant"
)

// Meta allocates tagCode densely from 1, so the normal lookup path can avoid
// Go map hashing. Codes above this bound retain the map fallback: besides
// supporting exceptionally large tables, that prevents a corrupt WAL key from
// forcing an unbounded slice allocation during recovery.
const maxDenseWALTagCode = tagCode(1 << 20)

// walTagState is one dense tag's newest point; known distinguishes a code that
// has not been written from one whose timestamp is zero.
type walTagState struct {
	maxTimestamp int64
	lastValue    variant.Variant
	known        bool
}

// walTagIndex is the WAL's per-tag last-point state: the newest timestamp and
// value each tag has written. It drives deduplication, the minimum-interval
// rule and QueryLatest. Tag codes are dense from 1, so they are kept in a
// slice up to maxDenseWALTagCode and in a map above it.
//
// It has no lock of its own: every access runs with the owning walFile's mutex
// held (load and store are also called from NewWalFile, before publication).
type walTagIndex struct {
	tagStates       []walTagState
	tagMaxTimestamp map[tagCode]int64
	tagLastValue    map[tagCode]variant.Variant
	tagStateCount   int
}

// walFileEntry is one WAL file: its path, logical length and (unless buffering
// is disabled) its in-memory read cache.
type walFileEntry struct {
	fileName   string
	length     int64
	readBuffer *walReadBuffer
	// needsSort records that this file retained a timestamp older than the
	// previously accepted timestamp for the same tag. Ordered files can be
	// streamed directly into segment encoders without a flush-time copy/sort.
	needsSort bool
}

// WalFile is the File-like interface for the write-ahead log cache.
type WalFile interface {
	updateWalConfig(walConfig WalConfig)
	Write(key tagCode, timestamp int64, value variant.Variant) (bool, int, error)
	WriteBatch(entries []walDataEntry) (int, error)
	WriteRuns(runs []walDataRun) (int, error)
	ReadByTime(tag tagCode, starTime int64, endTime int64) ([]Point, error)
	snapshotTagTime() walTagSnapshot
	GetTagMaxTimestamp(key tagCode) (int64, variant.Variant, bool)
	SetLastPoint(key tagCode, ts int64, value variant.Variant)
	NeedFlush() bool
	FlushPending() error
	completeFileState() (count int, needsSort bool)
	forEachCompleteFile(limit int, fc func(fileIndex int, tag tagCode, timestamp int64, value variant.Variant, offset int64) bool) (int, error)
	retainWalFilePrefix(index int, truncateSize int64) error
	truncate(n int)
	removeOrphanedFiles()
	Close() error
}

// walFile is the write-ahead log: an active file plus complete files waiting to
// be encoded, with a per-tag last-point index in front of both.
type walFile struct {
	mutex           sync.Mutex
	walFiles        []walFileEntry
	spareReadBuffer *walReadBuffer
	lastPoints      walTagIndex

	writeFile   *os.File
	writeBuffer *bufio.Writer

	filePath      string
	dedupWindowMs int64
	minIntervalMs int64
	config        WalConfig
	policyEntries []walDataEntry
}

// NewWalFile opens or creates the WAL directory under dirPath, recovering
// every existing file. dedupWindowMs and minIntervalMs configure the write
// policies.
func NewWalFile(dirPath string, dedupWindowMs, minIntervalMs int64, walConfig WalConfig) (WalFile, error) {
	walConfig.setDefaultValues()
	filePath := filepath.Join(dirPath, "wal")
	tms, err := GetWalFileTms(filePath)
	if err != nil {
		return nil, err
	}
	if len(tms) == 0 {
		createF, n, err := createTimestampFile(filePath, ".wal", Now().UnixNano())
		if err != nil {
			return nil, err
		}
		_ = createF.Close()
		tms = []int64{n}
	}
	walFiles := make([]walFileEntry, len(tms))
	tagMaxTimestamp := make(map[tagCode]int64)
	tagLastValue := make(map[tagCode]variant.Variant)
	for i, t := range tms {
		walFiles[i].fileName = filepath.Join(filePath, strconv.FormatInt(t, 10)+".wal")
		walFiles[i].readBuffer, walFiles[i].length, err = getAllData(walFiles[i].fileName, walConfig.MaxBufferBatchSize)
		if err != nil {
			err = os.Truncate(walFiles[i].fileName, walFiles[i].length)
			if err != nil {
				return nil, err
			}
		}
		walFiles[i].readBuffer.forEach(func(key tagCode, timestamp int64, value variant.Variant) bool {
			maxTs, ok := tagMaxTimestamp[key]
			if ok && timestamp < maxTs {
				walFiles[i].needsSort = true
			}
			if !ok || timestamp > maxTs {
				tagMaxTimestamp[key] = timestamp
				tagLastValue[key] = value
			}
			return true
		})
		if walConfig.CloseBuffer {
			walFiles[i].readBuffer = newWalReadBuffer(walConfig.MaxBufferBatchSize)
		}
	}

	file, err := os.OpenFile(walFiles[len(walFiles)-1].fileName, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}

	wls := &walFile{
		writeFile:     file,
		writeBuffer:   bufio.NewWriter(file),
		walFiles:      walFiles,
		lastPoints:    walTagIndex{tagMaxTimestamp: tagMaxTimestamp, tagLastValue: tagLastValue},
		filePath:      filePath,
		dedupWindowMs: dedupWindowMs,
		minIntervalMs: minIntervalMs,
		config:        walConfig,
	}
	// Move normal dense codes out of the recovery maps once. Subsequent grouped
	// batches use direct indexed state reads and writes.
	for key, maxTs := range tagMaxTimestamp {
		if key > maxDenseWALTagCode {
			continue
		}
		wls.lastPoints.store(key, maxTs, tagLastValue[key])
		delete(tagMaxTimestamp, key)
		delete(tagLastValue, key)
	}
	wls.lastPoints.tagStateCount += len(tagMaxTimestamp)
	return wls, err
}

// load returns key's newest point and whether one was recorded.
func (t *walTagIndex) load(key tagCode) (int64, variant.Variant, bool) {
	if key <= maxDenseWALTagCode {
		index := int(key)
		if index < len(t.tagStates) {
			state := &t.tagStates[index]
			if state.known {
				return state.maxTimestamp, state.lastValue, true
			}
		}
	}
	maxTs, ok := t.tagMaxTimestamp[key]
	if !ok {
		return 0, variant.Variant{}, false
	}
	return maxTs, t.tagLastValue[key], true
}

// store records key's newest point, growing the dense state slice as codes
// arrive and falling back to a map for sparse high codes.
func (t *walTagIndex) store(key tagCode, maxTs int64, lastValue variant.Variant) {
	if key <= maxDenseWALTagCode {
		index := int(key)
		known := index < len(t.tagStates) && t.tagStates[index].known
		if index >= len(t.tagStates) {
			newLength := len(t.tagStates) * 2
			if newLength < 64 {
				newLength = 64
			}
			for newLength <= index {
				newLength *= 2
			}
			limit := int(maxDenseWALTagCode) + 1
			if newLength > limit {
				newLength = limit
			}
			states := make([]walTagState, newLength)
			copy(states, t.tagStates)
			t.tagStates = states
		}
		t.tagStates[index] = walTagState{
			maxTimestamp: maxTs,
			lastValue:    lastValue,
			known:        true,
		}
		if !known {
			t.tagStateCount++
		}
		return
	}
	if t.tagMaxTimestamp == nil {
		t.tagMaxTimestamp = make(map[tagCode]int64)
		t.tagLastValue = make(map[tagCode]variant.Variant)
	}
	if _, known := t.tagMaxTimestamp[key]; !known {
		t.tagStateCount++
	}
	t.tagMaxTimestamp[key] = maxTs
	t.tagLastValue[key] = lastValue
}

// updateWalConfig replaces the WAL settings and drops the spare read buffer
// when its chunk size no longer matches.
func (ws *walFile) updateWalConfig(walConfig WalConfig) {
	walConfig.setDefaultValues()
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	ws.config = walConfig
	if walConfig.CloseBuffer || (ws.spareReadBuffer != nil && ws.spareReadBuffer.chunkCap != walConfig.MaxBufferBatchSize) {
		ws.spareReadBuffer = nil
	}
}

// flushPending only flushes bytes already accepted by WriteBatch. WAL no
// longer owns an active accumulation chunk; tableBatcher is the sole batching
// layer.
func (ws *walFile) flushPending() error {
	if ws.writeBuffer == nil {
		return ErrorWALClose
	}
	return ws.writeBuffer.Flush()
}

// FlushPending writes the active file's buffered records to the OS.
func (ws *walFile) FlushPending() error {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	return ws.flushPending()
}

// GetTagMaxTimestamp returns the newest point of key, including the unflushed
// tail of the active file.
func (ws *walFile) GetTagMaxTimestamp(key tagCode) (int64, variant.Variant, bool) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()

	maxTs, maxVal, ok := ws.lastPoints.load(key)

	// Also scan the unflushed last chunk for newer data.
	fileIndex := len(ws.walFiles) - 1
	readBuffer := ws.walFiles[fileIndex].readBuffer
	if readBuffer.activeChunks > 0 {
		lastChunk := &readBuffer.chunks[readBuffer.activeChunks-1]
		for i, entryKey := range lastChunk.keys {
			if entryKey == key && lastChunk.timestamps[i] >= maxTs {
				maxTs = lastChunk.timestamps[i]
				maxVal = lastChunk.values[i]
				ok = true
			}
		}
	}

	if !ok {
		return 0, variant.Variant{}, false
	}
	return maxTs, maxVal, true
}

// SetLastPoint records (ts, value) as key's newest point when ts is newer.
func (ws *walFile) SetLastPoint(key tagCode, ts int64, value variant.Variant) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	if lp, _, ok := ws.lastPoints.load(key); !ok || ts > lp {
		ws.lastPoints.store(key, ts, value)
	}
}

// NeedFlush reports whether a complete (non-active) WAL file is waiting to be
// encoded.
func (ws *walFile) NeedFlush() bool {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	return len(ws.walFiles) > 1
}

// Close flushes and closes the active file. It is idempotent and returns the
// first error.
func (ws *walFile) Close() error {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()

	if ws.writeFile == nil {
		return nil
	}
	if err := ws.flushPending(); err != nil {
		return err
	}
	if err := ws.writeBuffer.Flush(); err != nil {
		return err
	}
	err := ws.writeFile.Close()
	if err != nil {
		return err
	}
	ws.writeFile = nil
	ws.spareReadBuffer = nil
	return err
}
