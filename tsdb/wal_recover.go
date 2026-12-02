package tsdb

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/mababaNiubi/variant"
)

// completeFileState snapshots the number of immutable WAL files and whether
// any of them retained late data. The caller passes count back to
// forEachCompleteFile so files rotated concurrently belong to the next flush.
func (ws *walFile) completeFileState() (count int, needsSort bool) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	count = len(ws.walFiles) - 1
	for i := 0; i < count; i++ {
		if ws.walFiles[i].needsSort {
			return count, true
		}
	}
	return count, false
}

// forEachCompleteFile streams every record of the complete files up to limit,
// holding the WAL lock only to snapshot the file list.
func (ws *walFile) forEachCompleteFile(limit int, fc func(fileIndex int, tag tagCode, timestamp int64, data variant.Variant, offset int64) bool) (int, error) {
	ws.mutex.Lock()
	available := len(ws.walFiles) - 1
	if limit < 0 || limit > available {
		limit = available
	}
	snapshot := ws.walFiles[:limit]
	closeBuffer := ws.config.CloseBuffer
	ws.mutex.Unlock()

	for i := 0; i < len(snapshot); i++ {
		if closeBuffer {
			stopped := false
			err := forEachWalFile(snapshot[i].fileName, func(tag tagCode, timestamp int64, data variant.Variant, offset int64) bool {
				if !fc(i, tag, timestamp, data, offset) {
					stopped = true
					return false
				}
				return true
			})
			if err != nil {
				return i, err
			}
			if stopped {
				return i, nil
			}
		} else {
			if !snapshot[i].readBuffer.forEach(func(tag tagCode, timestamp int64, value variant.Variant) bool {
				// In-memory entries cannot fail while being traversed, so repair
				// never needs a byte offset for this path.
				return fc(i, tag, timestamp, value, 0)
			}) {
				return i, nil
			}
		}
	}
	return len(snapshot), nil
}

// retainWalFilePrefix keeps the first index files and truncates the next one to
// truncateSize, so a partially encoded file can be retried.
func (ws *walFile) retainWalFilePrefix(index int, truncateSize int64) error {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	if index == len(ws.walFiles)-1 {
		err := ws.writeBuffer.Flush()
		if err != nil {
			return err
		}
		err = ws.writeFile.Truncate(truncateSize)
		if err != nil {
			return err
		}
	} else {
		err := os.Truncate(ws.walFiles[index].fileName, truncateSize)
		if err != nil {
			return err
		}
	}
	return nil
}

// truncate drops all but the first n file entries, keeping the active file.
func (ws *walFile) truncate(n int) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	if n <= 0 {
		return
	}
	if n >= len(ws.walFiles) {
		n = len(ws.walFiles) - 1
	}
	if n <= 0 {
		return
	}
	if !ws.config.CloseBuffer && ws.spareReadBuffer == nil {
		// The newest consumed file is normally the fullest candidate. Keep only
		// a bounded prefix from one buffer; older files remain available to GC.
		ws.spareReadBuffer = ws.walFiles[n-1].readBuffer
		ws.spareReadBuffer.resetForReuse(maxRetainedWALReadBufferBytes)
	}
	for i := 0; i < n; i++ {
		if err := os.Remove(ws.walFiles[i].fileName); err != nil {
			_ = os.Rename(ws.walFiles[i].fileName, ws.walFiles[i].fileName+".deleted")
		}
	}
	ws.walFiles = ws.walFiles[n:]
}

// removeOrphanedFiles deletes .wal files from disk that are no longer in the
// walFiles list. On some platforms (notably Windows) os.Remove inside
// truncate can fail when a file handle is not yet fully released, leaving
// consumed files on disk. This is called from Close after all handles are
// closed, so removal is guaranteed to succeed.
func (ws *walFile) removeOrphanedFiles() {
	ws.mutex.Lock()
	keep := make(map[string]bool, len(ws.walFiles))
	for i := range ws.walFiles {
		keep[ws.walFiles[i].fileName] = true
	}
	ws.mutex.Unlock()

	entries, err := os.ReadDir(ws.filePath)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		fullPath := filepath.Join(ws.filePath, entry.Name())
		if !keep[fullPath] {
			_ = os.Remove(fullPath)
		}
	}
}
