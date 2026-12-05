package tsdbv2

import (
	"errors"
	"io"
	"os"
)

const imageMemoryLimit = 4 << 20

// partImage stages a single extent until its directory and final header
// are known. The reserved prefix lets small flushes append in one write.
type partImage struct {
	dir   string
	buf   []byte
	spill *os.File
	size  int64 // includes the archive prefix
}

func newPartImage(dir string) *partImage {
	return &partImage{dir: dir, buf: make([]byte, archiveHeaderSize, 512), size: archiveHeaderSize}
}

func (s *partImage) Write(p []byte) (int, error) {
	if s.spill == nil && s.size+int64(len(p)) <= imageMemoryLimit {
		s.buf = append(s.buf, p...)
		s.size += int64(len(p))
		return len(p), nil
	}
	if s.spill == nil {
		f, err := os.CreateTemp(s.dir, ".qv-extent-*.tmp")
		if err != nil {
			return 0, err
		}
		s.spill = f
		if _, err = f.Write(s.buf); err != nil {
			return 0, err
		}
		s.buf = nil
	}
	n, err := s.spill.Write(p)
	s.size += int64(n)
	return n, err
}

func (s *partImage) patch(p []byte, off int64) error {
	if off < 0 || off > s.size-int64(len(p)) {
		return io.ErrShortWrite
	}
	if s.spill != nil {
		_, err := s.spill.WriteAt(p, off)
		return err
	}
	copy(s.buf[off:], p)
	return nil
}

func (s *partImage) appendTo(f *os.File, off int64) error {
	if s.spill == nil {
		_, err := f.WriteAt(s.buf, off)
		return err
	}
	_, err := io.CopyN(io.NewOffsetWriter(f, off), io.NewSectionReader(s.spill, 0, s.size), s.size)
	return err
}

func (s *partImage) close() error {
	s.buf = nil
	if s.spill == nil {
		return nil
	}
	f := s.spill
	s.spill = nil
	return errors.Join(f.Close(), os.Remove(f.Name()))
}
