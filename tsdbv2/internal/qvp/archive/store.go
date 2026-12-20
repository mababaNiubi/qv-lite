// Package archive 管理 QVA1 分区文件。写入完整的数据区正文，
// 按清单提供的编号恢复、读取和回收字节范围。
package archive

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// Ref 是清单使用的数据区编号。物理文件换代不改变编号。
type Ref struct {
	ID, Partition uint64
}

// QVA1 分区归档文件格式（p<分区号>-<12位代号>.qvp，可连续追加多个数据区）：
//
//	[QVA1 封套头 32B | QVP2 正文 1] [QVA1 封套头 32B | QVP2 正文 2] ...
//	封套头 32B："QVA1"(4B) | 正文长度 u64(8B) | partID u64(8B) | 分区号 u64(8B) | 前28B CRC(4B)
const (
	archiveMagic     = "QVA1"
	HeaderSize       = 32
	archiveRollBytes = 64 << 20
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
	err = f.reader.use(f.path, os.O_RDONLY, f.writer, func(fd *os.File) error {
		var e error
		n, e = fd.ReadAt(p, off)
		return e
	})
	return n, err
}

// Span 是分区文件中的一个不可变字节范围，偏移从正文开始。
type Span struct {
	file      *archiveFile
	off, size int64 // QVP2 body, offsets inside it are relative to off
}

func (s Span) Reader() *io.SectionReader { return io.NewSectionReader(s.file, s.off, s.size) }

func (s Span) Path() string { return s.file.path }
func (s Span) Size() int64  { return s.size }

// Store 独占分区归档文件、追加边界及固定容量的句柄槽。
// 调用方按自己的提交和快照时序发布与撤销数据区。
type Store struct {
	mu      sync.Mutex // protects file selection, append boundaries and reclamation
	dir     string
	roll    int64
	minBody int64
	serial  uint64
	handles archiveHandles
	active  map[uint64]*archiveFile
	files   map[string]*archiveFile
	index   map[Ref]Span
	pending map[*archiveFile]struct{} // retired files held open outside the DB
}

// New 创建归档所有者。rollBytes 为零时使用默认的文件换代目标。
func New(dir string, minBody, rollBytes int64) *Store {
	if rollBytes <= 0 {
		rollBytes = archiveRollBytes
	}
	return &Store{
		dir: dir, roll: rollBytes, minBody: minBody,
		active: make(map[uint64]*archiveFile), files: make(map[string]*archiveFile),
		index: make(map[Ref]Span),
	}
}

func Name(pid, serial uint64) string { return fmt.Sprintf("p%d-%012d.qvp", pid, serial) }

func (a *Store) file(pid, serial uint64) *archiveFile {
	return &archiveFile{path: filepath.Join(a.dir, Name(pid, serial)), pid: pid, serial: serial,
		reader: &a.handles.readers[serial%uint64(len(a.handles.readers))],
		writer: &a.handles.writers[serial%uint64(len(a.handles.writers))]}
}

func encodeArchiveHeader(ref Ref, size int64) []byte {
	var h [HeaderSize]byte
	copy(h[:], archiveMagic)
	le := binary.LittleEndian
	le.PutUint64(h[4:], uint64(size))
	le.PutUint64(h[12:], ref.ID)
	le.PutUint64(h[20:], ref.Partition)
	le.PutUint32(h[28:], disk.CRC32C(h[:28]))
	return h[:]
}

// NewImage 创建归档前的暂存镜像，调用者负责关闭它。
func (a *Store) NewImage() *Image { return newImage(a.dir) }

// Append 将完整镜像追加到分区文件，必要时新建一代。
// 返回的 Span 仍由调用方按清单提交顺序发布。
func (a *Store) Append(ref Ref, img *Image, fresh, durable bool) (Span, error) {
	size := img.size - HeaderSize
	if err := img.patch(encodeArchiveHeader(ref, size), 0); err != nil {
		return Span{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.retryRemovals()
	f := a.active[ref.Partition]
	create := fresh || f == nil || f.end+img.size > a.roll
	flags := os.O_RDWR
	if create {
		a.serial++
		f = a.file(ref.Partition, a.serial)
		flags |= os.O_CREATE | os.O_EXCL
	}
	start := f.end
	err := f.writer.use(f.path, flags, nil, func(fd *os.File) error {
		if err := img.appendTo(fd, start); err != nil {
			return err
		}
		if durable {
			return fd.Sync()
		}
		return nil
	})
	if err == nil && create && durable {
		err = disk.SyncDir(a.dir)
	}
	if err != nil {
		// Recovery trims any unpublished suffix before allowing the next append.
		return Span{}, err
	}
	span := Span{file: f, off: start + HeaderSize, size: size}
	f.end += img.size
	f.extents++
	a.index[ref] = span
	a.files[f.path] = f
	a.active[ref.Partition] = f
	return span, nil
}

func (a *Store) Lookup(ref Ref) (Span, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.index[ref]
	return s, ok
}

// Retire 在最后一个读者退出后撤销数据区。文件内已无活跃数据区时清理文件。
func (a *Store) Retire(ref Ref) error {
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

func (a *Store) retryRemovals() {
	for f := range a.pending {
		if a.remove(f) == nil {
			delete(a.pending, f)
		}
	}
}

func (a *Store) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.retryRemovals()
	return a.handles.close()
}

func (a *Store) remove(f *archiveFile) error {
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
