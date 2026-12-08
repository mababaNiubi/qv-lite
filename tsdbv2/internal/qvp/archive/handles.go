package archive

import (
	"errors"
	"os"
	"sync"
)

// archiveHandle 在一次 I/O 期间独占或共享文件句柄。写入和同步独占写槽，
// 读取可接管空闲写句柄。写槽繁忙时，读者用自己的句柄读取已提交范围。
type archiveHandle struct {
	mu sync.RWMutex
	f  *os.File
}

func (h *archiveHandle) use(path string, flags int, idleWriter *archiveHandle, op func(*os.File) error) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.f == nil || h.f.Name() != path {
		if err := h.closeLocked(); err != nil {
			return err
		}
		if idleWriter != nil {
			h.f = idleWriter.take(path)
		}
		if h.f == nil {
			f, err := os.OpenFile(path, flags, 0o644)
			if err != nil {
				return err
			}
			h.f = f
		}
	}
	return op(h.f)
}

// Keep the existing read/write descriptor in the reader slot. A subsequent
// append can open its writer without delaying reads of the committed prefix.
func (h *archiveHandle) take(path string) *os.File {
	if !h.mu.TryLock() {
		return nil
	}
	defer h.mu.Unlock()
	if h.f == nil || h.f.Name() != path {
		return nil
	}
	f := h.f
	h.f = nil
	return f
}

// A busy or evicted slot is a cache miss. A read error is returned as-is.
func (h *archiveHandle) readIfOpen(path string, p []byte, off int64) (int, error, bool) {
	if !h.mu.TryRLock() {
		return 0, nil, false
	}
	defer h.mu.RUnlock()
	if h.f == nil || h.f.Name() != path {
		return 0, nil, false
	}
	n, err := h.f.ReadAt(p, off)
	return n, err, true
}

func (h *archiveHandle) closeLocked() error {
	if h.f == nil {
		return nil
	}
	err := h.f.Close()
	h.f = nil
	return err
}

func (h *archiveHandle) drop(path string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.f != nil && (path == "" || path == h.f.Name()) {
		return h.closeLocked()
	}
	return nil
}

type archiveHandles struct {
	readers [32]archiveHandle
	writers [8]archiveHandle
}

func (h *archiveHandles) close() error {
	var err error
	for i := range h.readers {
		err = errors.Join(err, h.readers[i].drop(""))
	}
	for i := range h.writers {
		err = errors.Join(err, h.writers[i].drop(""))
	}
	return err
}
