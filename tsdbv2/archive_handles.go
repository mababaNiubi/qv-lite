package tsdbv2

import (
	"errors"
	"os"
	"sync"
)

// A slot pins its handle for the duration of an I/O. Appends and fsync
// hold the writer slot exclusively. Reads may borrow an idle writer or
// open an independent read-only handle while an append is in progress.
type archiveHandle struct {
	mu sync.RWMutex
	f  *os.File
}

func (h *archiveHandle) use(path string, flags int, op func(*os.File) error) error {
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

// A busy or evicted slot is a cache miss. An actual read error must reach
// the caller, even if the other slot also holds this file.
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
