package tsdb

import (
	"encoding/binary"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/mababaNiubi/variant"
)

// batchWritePool reuses the byte buffer that serializes one WAL batch.
var batchWritePool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 512*1024)
		return &buf
	},
}

// walDataEntry is one record to append; EndPosition is filled with the offset
// just past it once written.
type walDataEntry struct {
	EndPosition int64
	Key         tagCode
	Timestamp   int64
	Value       variant.Variant
}

// walDataRun is the prepared unit handed from tableBatcher to the WAL. Points
// stay in their pooled per-tag buffer; only this small run descriptor is built.
type walDataRun struct {
	Key    tagCode
	Points []rawWritePoint
}

// Write appends one point, applying the dedup and minimum-interval policies.
// It reports whether the point was written and which file holds it.
func (ws *walFile) Write(key tagCode, timestamp int64, value variant.Variant) (bool, int, error) {
	entry := []walDataEntry{{Key: key, Timestamp: timestamp, Value: value}}
	written, err := ws.WriteBatch(entry)
	ws.mutex.Lock()
	fileIndex := len(ws.walFiles) - 1
	ws.mutex.Unlock()
	return written == 1, fileIndex, err
}

// WriteBatch appends a prepared batch directly to the physical WAL. The caller
// guarantees one contiguous, timestamp-ordered run per tag; runs do not need
// to be ordered by tagCode. tableBatcher owns buffering, tag resolution and
// batch-internal sorting.
func (ws *walFile) WriteBatch(entries []walDataEntry) (int, error) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	return ws.writeBatchLocked(entries)
}

// writeBatchLocked appends entries to the active file, applying the dedup and
// interval policies, then rotates the file when it reached its size limit.
func (ws *walFile) writeBatchLocked(entries []walDataEntry) (int, error) {
	if ws.writeFile == nil || ws.writeBuffer == nil {
		return 0, ErrorWALClose
	}
	if len(entries) == 0 {
		return 0, nil
	}

	fileIndex := len(ws.walFiles) - 1
	if ws.config.MaxFileNumber > 0 &&
		ws.walFiles[fileIndex].length >= ws.config.MaxFileSize &&
		len(ws.walFiles) >= ws.config.MaxFileNumber {
		return 0, ErrorWALCacheFull
	}

	ent := &ws.walFiles[fileIndex]
	startLength := ent.length
	for i := range entries {
		entries[i].EndPosition = 0
	}
	batchPtr := batchWritePool.Get().(*[]byte)
	batchBuf := (*batchPtr)[:0]
	defer func() {
		*batchPtr = batchBuf[:0]
		batchWritePool.Put(batchPtr)
	}()
	newLength := startLength
	var err error
	batchBuf, newLength, err = ws.dedupRuns(entries, batchBuf, startLength, &ent.needsSort)
	if err != nil {
		return 0, err
	}

	if len(batchBuf) > 0 {
		if _, err := ws.writeBuffer.Write(batchBuf); err != nil {
			return 0, err
		}
		if err := ws.writeBuffer.Flush(); err != nil {
			return 0, err
		}
	}

	ent.length = newLength
	written := 0
	for i := range entries {
		if entries[i].EndPosition <= startLength {
			continue
		}
		written++
		if !ws.config.CloseBuffer {
			ent.readBuffer.append(entries[i])
		}
	}
	if err := ws.rotateIfFull(); err != nil {
		return written, err
	}
	return written, nil
}

// WriteRuns is the tableBatcher fast path. With no sampling/dedup policy (the
// normal configuration), every prepared point is accepted, so the WAL can
// serialize pooled tag runs directly and append them to the decoded read cache
// after the file write succeeds. Explicit policies retain WriteBatch's exact
// filtering semantics through a reusable compatibility buffer.
func (ws *walFile) WriteRuns(runs []walDataRun) (int, error) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	if len(runs) == 0 {
		return 0, nil
	}
	if ws.minIntervalMs > 0 || ws.dedupWindowMs > 0 {
		entries := ws.policyEntries[:0]
		for i := range runs {
			run := &runs[i]
			for j := range run.Points {
				point := &run.Points[j]
				entries = append(entries, walDataEntry{Key: run.Key, Timestamp: point.timestamp, Value: point.value})
			}
		}
		written, err := ws.writeBatchLocked(entries)
		clear(entries)
		ws.policyEntries = entries[:0]
		return written, err
	}
	if ws.writeFile == nil || ws.writeBuffer == nil {
		return 0, ErrorWALClose
	}

	fileIndex := len(ws.walFiles) - 1
	if ws.config.MaxFileNumber > 0 &&
		ws.walFiles[fileIndex].length >= ws.config.MaxFileSize &&
		len(ws.walFiles) >= ws.config.MaxFileNumber {
		return 0, ErrorWALCacheFull
	}

	ent := &ws.walFiles[fileIndex]
	startLength := ent.length
	batchPtr := batchWritePool.Get().(*[]byte)
	batchBuf := (*batchPtr)[:0]
	defer func() {
		*batchPtr = batchBuf[:0]
		batchWritePool.Put(batchPtr)
	}()

	newLength := startLength
	written := 0
	for i := range runs {
		run := &runs[i]
		maxTimestamp, lastValue, known := ws.lastPoints.load(run.Key)
		for j := range run.Points {
			point := &run.Points[j]
			var dataLen int64
			var err error
			batchBuf, dataLen, err = appendSerialized(batchBuf, run.Key, point.timestamp, point.value)
			if err != nil {
				return 0, err
			}
			newLength += dataLen
			written++
			if known && point.timestamp < maxTimestamp {
				ent.needsSort = true
			}
			if !known || point.timestamp >= maxTimestamp {
				maxTimestamp, lastValue, known = point.timestamp, point.value, true
			}
		}
		if known {
			ws.lastPoints.store(run.Key, maxTimestamp, lastValue)
		}
	}

	if len(batchBuf) > 0 {
		if _, err := ws.writeBuffer.Write(batchBuf); err != nil {
			return 0, err
		}
		if err := ws.writeBuffer.Flush(); err != nil {
			return 0, err
		}
	}
	ent.length = newLength
	if !ws.config.CloseBuffer {
		for i := range runs {
			run := &runs[i]
			for j := range run.Points {
				point := &run.Points[j]
				ent.readBuffer.appendValue(run.Key, point.timestamp, point.value)
			}
		}
	}
	if err := ws.rotateIfFull(); err != nil {
		return written, err
	}
	return written, nil
}

// dedupRuns processes the prepared shape directly: each tag occupies one
// contiguous timestamp-ordered run. Tag-code order itself is not required, so
// the running (maxTimestamp, lastValue) lives in locals and global state is
// written once per run instead of once per entry. Must be called with ws.mutex
// held.
func (ws *walFile) dedupRuns(chunk []walDataEntry, batchBuf []byte, length int64, needsSort *bool) ([]byte, int64, error) {
	var curKey tagCode
	var curMax int64
	var curLast variant.Variant
	prevKnown := false
	haveRun := false
	for i := range chunk {
		e := &chunk[i]
		if !haveRun || e.Key != curKey {
			// Publish the previous run's final state once.
			if haveRun {
				ws.lastPoints.store(curKey, curMax, curLast)
			}
			curKey = e.Key
			curMax, curLast, prevKnown = ws.lastPoints.load(curKey)
			haveRun = true
		}
		if prevKnown {
			if e.Timestamp < curMax {
				// With no sampling/dedup policy configured, retain late data.
				// Mark the file so only this uncommon case pays for a global
				// flush-time reorder. Under an explicit policy, preserve the
				// historical behavior and reject older points.
				if ws.minIntervalMs > 0 || ws.dedupWindowMs > 0 {
					continue
				}
			} else {
				if ws.minIntervalMs > 0 && e.Timestamp-curMax < ws.minIntervalMs {
					continue
				}
				if ws.dedupWindowMs > 0 && e.Timestamp-curMax <= ws.dedupWindowMs && curLast.IsEqual(e.Value) {
					continue
				}
			}
		}
		var dataLen int64
		var err error
		batchBuf, dataLen, err = appendSerialized(batchBuf, e.Key, e.Timestamp, e.Value)
		if err != nil {
			return batchBuf, length, err
		}
		length += dataLen
		e.EndPosition = length
		if prevKnown && e.Timestamp < curMax && needsSort != nil {
			*needsSort = true
		}
		if !prevKnown || e.Timestamp >= curMax {
			curMax, curLast, prevKnown = e.Timestamp, e.Value, true
		}
	}
	if haveRun {
		ws.lastPoints.store(curKey, curMax, curLast)
	}
	return batchBuf, length, nil
}

// appendSerialized serializes (key, timestamp, value) and appends to dst.
// Returns the updated slice and the byte length of the appended record.
//
// Record layout (big-endian): [4B totalLen][4B key][8B ts][value binary].
// The value is appended directly via Variant.AppendBinary (which appends to dst
// and never allocates when capacity allows) and the length header is backfilled,
// avoiding a per-entry allocation in the hot flushPending loop.
func appendSerialized(dst []byte, key tagCode, timestamp int64, value variant.Variant) ([]byte, int64, error) {
	start := len(dst)
	// Reserve the 16-byte header (4 len + 4 key + 8 ts).
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(dst[start+4:start+8], uint32(key))
	binary.BigEndian.PutUint64(dst[start+8:start+16], uint64(timestamp))
	dst = value.AppendBinary(dst)
	totalDataLen := len(dst) - start - 4
	binary.BigEndian.PutUint32(dst[start:start+4], uint32(totalDataLen))
	return dst, int64(4 + totalDataLen), nil
}

// rotateIfFull flushes and rotates the WAL file when the size threshold is reached.
func (ws *walFile) rotateIfFull() error {
	fileIndex := len(ws.walFiles) - 1
	if ws.walFiles[fileIndex].length >= ws.config.MaxFileSize {
		if err := ws.writeBuffer.Flush(); err != nil {
			return err
		}
		// Keep the full last file in place when the configured file limit has
		// been reached. The next batch receives ErrorWALCacheFull, allowing the
		// table to drain complete files before retrying without exceeding the
		// configured bound.
		if ws.config.MaxFileNumber > 0 && len(ws.walFiles) >= ws.config.MaxFileNumber {
			return nil
		}
		if err := ws.addWalFile(); err != nil {
			return err
		}
	}
	return nil
}

// addWalFile closes the active file and opens the next one, one nanosecond
// after the previous name.
func (ws *walFile) addWalFile() error {
	lastName := filepath.Base(ws.walFiles[len(ws.walFiles)-1].fileName)
	lastTimestamp, err := strconv.ParseInt(strings.TrimSuffix(lastName, ".wal"), 10, 64)
	if err != nil {
		return err
	}
	file, _, err := createTimestampFile(ws.filePath, ".wal", lastTimestamp+1)
	if err != nil {
		return err
	}
	err = ws.writeFile.Close()
	if err != nil {
		file.Close()
		return err
	}
	readBuffer := ws.spareReadBuffer
	if readBuffer == nil || readBuffer.chunkCap != ws.config.MaxBufferBatchSize {
		readBuffer = newWalReadBuffer(ws.config.MaxBufferBatchSize)
	} else {
		ws.spareReadBuffer = nil
	}
	ws.walFiles = append(ws.walFiles, walFileEntry{
		fileName:   file.Name(),
		length:     0,
		readBuffer: readBuffer,
	})
	ws.writeFile = file
	ws.writeBuffer.Reset(file)
	return err
}
