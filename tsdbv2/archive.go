package tsdbv2

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	archiveMagic      = "QVA1"
	archiveHeaderSize = 32
	archiveRollBytes  = 64 << 20
)

type archiveFile struct {
	pid, serial    uint64
	path           string
	end            int64
	broken         bool
	brokenAt       int64
	extents        int // includes extents still pinned by old snapshots
	reader, writer *archiveHandle
}

func (f *archiveFile) ReadAt(p []byte, off int64) (n int, err error) {
	if n, err, ok := f.reader.readIfOpen(f.path, p, off); ok {
		return n, err
	}
	if n, err, ok := f.writer.readIfOpen(f.path, p, off); ok {
		return n, err
	}
	err = f.reader.use(f.path, os.O_RDONLY, func(fd *os.File) error {
		var e error
		n, e = fd.ReadAt(p, off)
		return e
	})
	return n, err
}

type archiveSpan struct {
	file      *archiveFile
	off, size int64 // QVP2 body, offsets inside it are relative to off
}

func (s archiveSpan) reader() *io.SectionReader { return io.NewSectionReader(s.file, s.off, s.size) }

type archiveStore struct {
	mu      sync.Mutex // protects file selection, append boundaries and reclamation
	dir     string
	roll    int64
	serial  uint64
	handles archiveHandles
	active  map[uint64]*archiveFile
	files   map[string]*archiveFile
	index   map[partRef]archiveSpan
	pending map[*archiveFile]struct{} // retired files held open outside the DB
}

func newArchiveStore(dir string) *archiveStore {
	return &archiveStore{
		dir: dir, roll: archiveRollBytes,
		active: make(map[uint64]*archiveFile), files: make(map[string]*archiveFile),
		index: make(map[partRef]archiveSpan),
	}
}

func archiveName(pid, serial uint64) string { return fmt.Sprintf("p%d-%012d.qvp", pid, serial) }

func (a *archiveStore) file(pid, serial uint64) *archiveFile {
	return &archiveFile{path: filepath.Join(a.dir, archiveName(pid, serial)), pid: pid, serial: serial,
		reader: &a.handles.readers[serial%uint64(len(a.handles.readers))],
		writer: &a.handles.writers[serial%uint64(len(a.handles.writers))]}
}

func encodeArchiveHeader(ref partRef, size int64) []byte {
	var h [archiveHeaderSize]byte
	copy(h[:], archiveMagic)
	le := binary.LittleEndian
	le.PutUint64(h[4:], uint64(size))
	le.PutUint64(h[12:], ref.id)
	le.PutUint64(h[20:], ref.pid)
	le.PutUint32(h[28:], crc32c(h[:28]))
	return h[:]
}

func (a *archiveStore) append(ref partRef, img *partImage, fresh, durable bool) (archiveSpan, error) {
	size := img.size - archiveHeaderSize
	if err := img.patch(encodeArchiveHeader(ref, size), 0); err != nil {
		return archiveSpan{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.retryRemovals()
	f := a.active[ref.pid]
	create := fresh || f == nil || f.end+img.size > a.roll
	flags := os.O_RDWR
	if create {
		a.serial++
		f = a.file(ref.pid, a.serial)
		flags |= os.O_CREATE | os.O_EXCL
	}
	start := f.end
	err := f.writer.use(f.path, flags, func(fd *os.File) error {
		if err := img.appendTo(fd, start); err != nil {
			return err
		}
		if durable {
			return fd.Sync()
		}
		return nil
	})
	if err == nil && create && durable {
		err = syncDir(a.dir)
	}
	if err != nil {
		// Recovery trims any unpublished suffix before allowing the next append.
		return archiveSpan{}, err
	}
	span := archiveSpan{file: f, off: start + archiveHeaderSize, size: size}
	f.end += img.size
	f.extents++
	a.index[ref] = span
	a.files[f.path] = f
	a.active[ref.pid] = f
	return span, nil
}

func (a *archiveStore) lookup(ref partRef) (archiveSpan, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.index[ref]
	return s, ok
}

// Called once per retired logical extent after its last reader releases it.
func (a *archiveStore) retire(ref partRef) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.index[ref]
	if !ok {
		return nil
	}
	delete(a.index, ref)
	f := s.file
	f.extents--
	if f.extents == 0 {
		if err := a.remove(f); err != nil {
			if a.pending == nil {
				a.pending = make(map[*archiveFile]struct{})
			}
			a.pending[f] = struct{}{}
			return err
		}
	}
	return nil
}

func (a *archiveStore) retryRemovals() {
	for f := range a.pending {
		if a.remove(f) == nil {
			delete(a.pending, f)
		}
	}
}

func (a *archiveStore) close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.retryRemovals()
	return a.handles.close()
}

func (a *archiveStore) remove(f *archiveFile) error {
	if a.active[f.pid] == f {
		delete(a.active, f.pid)
	}
	if err := errors.Join(f.reader.drop(f.path), f.writer.drop(f.path)); err != nil {
		return err
	}
	if err := os.Remove(f.path); err != nil && !os.IsNotExist(err) {
		return err
	}
	delete(a.files, f.path)
	return nil
}
