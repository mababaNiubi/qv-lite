package archive

import (
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

func ParseName(name string) (pid, serial uint64, ok bool) {
	head, tail, ok := strings.Cut(name, "-")
	if !ok || !strings.HasPrefix(head, "p") || !strings.HasSuffix(tail, ".qvp") {
		return 0, 0, false
	}
	pid, e := strconv.ParseUint(head[1:], 10, 64)
	serial, e2 := strconv.ParseUint(strings.TrimSuffix(tail, ".qvp"), 10, 64)
	return pid, serial, e == nil && e2 == nil && name == Name(pid, serial)
}

// Discover 在表打开期间扫描归档并定位清单要求的正文。扫描只读。
// 损坏的封套可能挡住后面的已提交数据区，必须等调用方验证完清单再修剪。
func (a *Store) Discover(live map[Ref]struct{}) error {
	entries, err := os.ReadDir(a.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		pid, serial, ok := ParseName(entry.Name())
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

func (a *Store) scan(f *archiveFile, live map[Ref]struct{}) error {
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
	var h [HeaderSize]byte
	le := binary.LittleEndian
	var off int64
	for off <= f.end-HeaderSize {
		if _, err := fd.ReadAt(h[:], off); err != nil {
			return err
		}
		if string(h[:4]) != archiveMagic || le.Uint32(h[28:]) != disk.CRC32C(h[:28]) {
			break
		}
		size := int64(le.Uint64(h[4:]))
		ref := Ref{ID: le.Uint64(h[12:]), Partition: le.Uint64(h[20:])}
		if ref.Partition != f.pid || size < a.minBody || size > f.end-off-HeaderSize {
			break
		}
		off += HeaderSize
		if _, ok := live[ref]; ok {
			if _, seen := a.index[ref]; seen {
				return fmt.Errorf("duplicate live extent %v", ref)
			}
			a.index[ref] = Span{file: f, off: off, size: size}
		}
		off += size
	}
	f.broken, f.brokenAt = off != f.end, off
	return nil
}

// Missing 给缺失的数据区定位错误原因。无法证明边界时，由打开流程保留原文件。
func (a *Store) Missing(ref Ref) error {
	for _, f := range a.files {
		if f.pid == ref.Partition && f.broken {
			return fmt.Errorf("tsdbv2: committed extent %d missing in partition %d; invalid archive envelope at %s offset %d", ref.ID, ref.Partition, f.path, f.brokenAt)
		}
	}
	return os.ErrNotExist
}

// Reconcile 在调用者验证清单后修剪旧尾，选出各分区可继续追加的文件。
// 文件中部的失效范围随旧文件整代回收。
func (a *Store) Reconcile(live map[Ref]struct{}) error {
	used := make(map[*archiveFile]int64)
	ends := make(map[*archiveFile]int64)
	for ref, span := range a.index {
		if _, ok := live[ref]; !ok {
			delete(a.index, ref)
			continue
		}
		ends[span.file] = max(ends[span.file], span.off+span.size)
		span.file.extents++
		used[span.file] += span.size + HeaderSize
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
		f.dead = end - used[f]
		if f.dead > 0 {
			a.consider(f)
			continue
		}
		if current := a.active[f.pid]; current == nil || current.serial < f.serial {
			a.active[f.pid] = f
		}
	}
	return nil
}
