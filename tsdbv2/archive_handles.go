package tsdbv2

import (
	"errors"
	"os"
	"sync"
)

// Each slot pins its handle for the duration of an I/O. Read-only handles
// are independent of writers so a foreground read never waits for fsync.
type archiveHandle struct {
	mu sync.RWMutex
	f  *os.File
}

func (h *archiveHandle) use(path string, flags int, op func(*os.File) error) error {
	h.mu.RLock()
	if h.f != nil && h.f.Name() == path {
		defer h.mu.RUnlock()
		return op(h.f)
	}
	h.mu.RUnlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.f == nil || h.f.Name() != path {
		if err := h.closeLocked(); err != nil {
			return err
		}
		f, err := os.OpenFile(path, flags, 0o644)
		if err != nil {
			return err
		}
		h.f = f
	}
	return op(h.f)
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
