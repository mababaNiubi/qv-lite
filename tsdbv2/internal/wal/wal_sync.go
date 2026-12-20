package wal

import (
	"os"
	"path/filepath"
)

// 固定本次同步的文件和水位，再释放追加锁。轮转时由同步方关闭原写句柄。
func (w *segmentLog) syncFiles(syncSegments func([]walSegment, *os.File) error) error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()

	w.mu.Lock()
	current := w.f
	through := w.nextSeq - 1
	var closed []walSegment
	if current != nil {
		// Appends only change the last segment. syncMu keeps these closed
		// segments live, and rotateLocked hands us ownership of current.
		closed = w.segments[:len(w.segments)-1]
		w.syncing = current
	}
	w.mu.Unlock()

	if current == nil {
		return nil
	}
	err := syncSegments(closed, current)
	w.mu.Lock()
	rotated := current != w.f
	w.syncing = nil
	w.mu.Unlock()
	if rotated {
		if closeErr := current.Close(); err == nil {
			err = closeErr
		}
	}
	if err == nil {
		w.mu.Lock()
		w.syncedThrough = through
		w.dirty.Store(w.nextSeq-1 > through)
		w.mu.Unlock()
	}
	return err
}

func (w *segmentLog) syncSegments(closed []walSegment, current *os.File) error {
	for _, seg := range closed {
		if seg.maxSeq <= w.syncedThrough {
			continue
		}
		f, err := os.OpenFile(filepath.Join(w.dir, seg.name), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		err = f.Sync()
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return err
		}
	}
	return syncActiveWAL(current)
}
