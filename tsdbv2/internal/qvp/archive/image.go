package archive

import (
	"errors"
	"io"
	"os"
)

const imageMemoryLimit = 4 << 20

// Image 暂存一个数据区，直到正文目录、长度和头部齐全。
// 小镜像留在内存，超过阈值便转到临时文件。预留的封套位置
// 使小镜像可以在一次文件追加中写入。成功追加或放弃时都由调用者关闭。
type Image struct {
	dir   string
	buf   []byte
	spill *os.File
	size  int64 // includes the archive prefix
}

func newImage(dir string) *Image {
	return &Image{dir: dir, buf: make([]byte, HeaderSize, 512), size: HeaderSize}
}

func (s *Image) Write(p []byte) (int, error) {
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

// PatchHeader 补写数据区的正文头。归档封套由 Store.Append 填充。
func (s *Image) PatchHeader(p []byte) error { return s.patch(p, HeaderSize) }

func (s *Image) patch(p []byte, off int64) error {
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

func (s *Image) appendTo(f *os.File, off int64) error {
	if s.spill == nil {
		_, err := f.WriteAt(s.buf, off)
		return err
	}
	_, err := io.CopyN(io.NewOffsetWriter(f, off), io.NewSectionReader(s.spill, 0, s.size), s.size)
	return err
}

func (s *Image) Close() error {
	s.buf = nil
	if s.spill == nil {
		return nil
	}
	f := s.spill
	s.spill = nil
	return errors.Join(f.Close(), os.Remove(f.Name()))
}
