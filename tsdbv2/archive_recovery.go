package tsdbv2

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

func syncDir(path string) error {
	// On Windows durable append uses FlushFileBuffers on the data handle.
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func parseArchiveName(name string) (pid, serial uint64, ok bool) {
	head, tail, ok := strings.Cut(name, "-")
	if !ok || !strings.HasPrefix(head, "p") || !strings.HasSuffix(tail, ".qvp") {
		return 0, 0, false
	}
	pid, e := strconv.ParseUint(head[1:], 10, 64)
	serial, e2 := strconv.ParseUint(strings.TrimSuffix(tail, ".qvp"), 10, 64)
	return pid, serial, e == nil && e2 == nil && name == archiveName(pid, serial)
}

// Discovery is read-only. A broken envelope can hide a committed sibling;
// validate every manifest reference before reclaiming even one byte.
func (a *archiveStore) discover(live map[partRef]struct{}) error {
	entries, err := os.ReadDir(a.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		pid, serial, ok := parseArchiveName(entry.Name())
		if !ok || entry.IsDir() {
			continue
		}
		f := a.file(pid, serial)
		a.files[f.path] = f
		a.serial = max(a.serial, serial)
		if err := a.scan(f, live); err != nil {
			return fmt.Errorf("scan archive %s: %w", f.path, err)
		}
	}
	return nil
}

func (a *archiveStore) scan(f *archiveFile, live map[partRef]struct{}) error {
	fd, err := os.Open(f.path)
	if err != nil {
		return err
	}
	defer fd.Close()
	st, err := fd.Stat()
	if err != nil {
		return err
	}
	f.end = st.Size()
	var h [archiveHeaderSize]byte
	le := binary.LittleEndian
	var off int64
	for off <= f.end-archiveHeaderSize {
		if _, err := fd.ReadAt(h[:], off); err != nil {
			return err
		}
		if string(h[:4]) != archiveMagic || le.Uint32(h[28:]) != crc32c(h[:28]) {
			break
		}
		size := int64(le.Uint64(h[4:]))
		ref := partRef{id: le.Uint64(h[12:]), pid: le.Uint64(h[20:])}
		if ref.pid != f.pid || size < partHeaderSize+partFooterSize || size > f.end-off-archiveHeaderSize {
			break
		}
		off += archiveHeaderSize
		if _, ok := live[ref]; ok {
			if _, seen := a.index[ref]; seen {
				return fmt.Errorf("duplicate live extent %v", ref)
			}
			a.index[ref] = archiveSpan{file: f, off: off, size: size}
		}
		off += size
	}
	f.broken, f.brokenAt = off != f.end, off
	return nil
}

// A missing manifest reference may lie past a torn envelope. Preserve
// the whole file when the extent boundary cannot be proven.
func (a *archiveStore) missing(ref partRef, looseErr error) error {
	for _, f := range a.files {
		if f.pid == ref.pid && f.broken {
			return fmt.Errorf("tsdbv2: committed extent %d missing in partition %d; invalid archive envelope at %s offset %d", ref.id, ref.pid, f.path, f.brokenAt)
		}
	}
	return looseErr
}

// The last live extent sets the append boundary. Dead interior extents
// disappear with the generation on the next merge or expiry.
func (a *archiveStore) reconcile(live map[partRef]struct{}) error {
	ends := make(map[*archiveFile]int64)
	for ref, span := range a.index {
		if _, ok := live[ref]; !ok {
			delete(a.index, ref)
			continue
		}
		ends[span.file] = max(ends[span.file], span.off+span.size)
		span.file.extents++
	}
	for _, f := range a.files {
		end := ends[f]
		if end == 0 {
			if err := a.remove(f); err != nil {
				return err
			}
			continue
		}
		if f.end != end {
			if err := os.Truncate(f.path, end); err != nil {
				return err
			}
			f.end = end
		}
		if current := a.active[f.pid]; current == nil || current.serial < f.serial {
			a.active[f.pid] = f
		}
	}
	return nil
}

// Preserve only this damaged QVP2 body. Defer changing the manifest until
// the copy is complete, so recovery can safely retry after an interruption.
func preserveDamaged(r io.Reader, path string, durable bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	if err == nil && durable {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil && durable {
		err = syncDir(dir)
	}
	return err
}
