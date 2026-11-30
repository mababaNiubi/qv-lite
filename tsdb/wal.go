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

type walTagState struct {
	maxTimestamp int64
	lastValue    variant.Variant
	known        bool
}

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

type walFile struct {
	mutex           sync.Mutex
	walFiles        []walFileEntry
	spareReadBuffer *walReadBuffer
	tagStates       []walTagState
	tagMaxTimestamp map[tagCode]int64
	tagLastValue    map[tagCode]variant.Variant
	tagStateCount   int

	writeFile   *os.File
	writeBuffer *bufio.Writer

	filePath      string
	dedupWindowMs int64
	minIntervalMs int64
	config        WalConfig
	policyEntries []walDataEntry
}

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
		writeFile:       file,
		writeBuffer:     bufio.NewWriter(file),
		walFiles:        walFiles,
		tagMaxTimestamp: tagMaxTimestamp,
		tagLastValue:    tagLastValue,
		filePath:        filePath,
		dedupWindowMs:   dedupWindowMs,
		minIntervalMs:   minIntervalMs,
		config:          walConfig,
	}
	// Move normal dense codes out of the recovery maps once. Subsequent grouped
	// batches use direct indexed state reads and writes.
	for key, maxTs := range tagMaxTimestamp {
		if key > maxDenseWALTagCode {
			continue
		}
		wls.storeTagState(key, maxTs, tagLastValue[key])
		delete(tagMaxTimestamp, key)
		delete(tagLastValue, key)
	}
	wls.tagStateCount += len(tagMaxTimestamp)
	return wls, err
}

func (ws *walFile) loadTagState(key tagCode) (int64, variant.Variant, bool) {
	if key <= maxDenseWALTagCode {
		index := int(key)
		if index < len(ws.tagStates) {
			state := &ws.tagStates[index]
			if state.known {
				return state.maxTimestamp, state.lastValue, true
			}
		}
	}
	maxTs, ok := ws.tagMaxTimestamp[key]
	if !ok {
		return 0, variant.Variant{}, false
	}
	return maxTs, ws.tagLastValue[key], true
}

func (ws *walFile) storeTagState(key tagCode, maxTs int64, lastValue variant.Variant) {
	if key <= maxDenseWALTagCode {
		index := int(key)
		known := index < len(ws.tagStates) && ws.tagStates[index].known
		if index >= len(ws.tagStates) {
			newLength := len(ws.tagStates) * 2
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
			copy(states, ws.tagStates)
			ws.tagStates = states
		}
		ws.tagStates[index] = walTagState{
			maxTimestamp: maxTs,
			lastValue:    lastValue,
			known:        true,
		}
		if !known {
			ws.tagStateCount++
		}
		return
	}
	if ws.tagMaxTimestamp == nil {
		ws.tagMaxTimestamp = make(map[tagCode]int64)
		ws.tagLastValue = make(map[tagCode]variant.Variant)
	}
	if _, known := ws.tagMaxTimestamp[key]; !known {
		ws.tagStateCount++
	}
	ws.tagMaxTimestamp[key] = maxTs
	ws.tagLastValue[key] = lastValue
}

func (s *walFile) updateWalConfig(walConfig WalConfig) {
	walConfig.setDefaultValues()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.config = walConfig
	if walConfig.CloseBuffer || (s.spareReadBuffer != nil && s.spareReadBuffer.chunkCap != walConfig.MaxBufferBatchSize) {
		s.spareReadBuffer = nil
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

func (ws *walFile) FlushPending() error {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	return ws.flushPending()
}

func (ws *walFile) GetTagMaxTimestamp(key tagCode) (int64, variant.Variant, bool) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()

	maxTs, maxVal, ok := ws.loadTagState(key)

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

func (ws *walFile) SetLastPoint(key tagCode, ts int64, value variant.Variant) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	if lp, _, ok := ws.loadTagState(key); !ok || ts > lp {
		ws.storeTagState(key, ts, value)
	}
}

func (ws *walFile) NeedFlush() bool {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	return len(ws.walFiles) > 1
}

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
