package engine

import (
	"cmp"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

// MANIFEST 文件格式（每张表一份追加式提交账本，小端，CRC32C）：
//
//	每条记录：[正文长度 u32(4B)] [正文 CRC u32(4B)] [正文]
//	正文（全 uvarint）：
//	  watermark | addsCount | (partID, partition)* | removesCount | (partID, partition)*
//	  | expireBefore | seriesBytes
//
// 一条记录代表一次原子提交（刷盘 / 合并 / 过期）；重开时记录数超过 1024 会压缩重写为 1 条。
const manifestRewriteAt = 1024

// partRef identifies a logical extent independently of its physical archive.
type partRef = archive.Ref

// manRecord is one atomic commit: the parts it adds, the parts it retires
// and the WAL sequence up to which everything is now on disk.
type manRecord struct {
	watermark    uint64
	adds         []partRef
	removes      []partRef
	expireBefore int64  // 过期下界，每条记录都携带
	seriesBytes  uint64 // durable length of a table's SERIES at checkpoint
}

func (r *manRecord) encode(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, r.watermark)
	for _, group := range [2][]partRef{r.adds, r.removes} {
		dst = binary.AppendUvarint(dst, uint64(len(group)))
		for _, p := range group {
			dst = binary.AppendUvarint(dst, p.ID)
			dst = binary.AppendUvarint(dst, p.Partition)
		}
	}
	dst = binary.AppendUvarint(dst, uint64(r.expireBefore))
	dst = binary.AppendUvarint(dst, max(r.seriesBytes, seriesFileHeaderSize))
	return dst
}

func (r *manRecord) decode(src []byte) error {
	r.adds = r.adds[:0]
	r.removes = r.removes[:0]
	r.expireBefore = 0
	r.seriesBytes = 0
	watermark, k := binary.Uvarint(src)
	if k <= 0 {
		return errCorrupt
	}
	r.watermark = watermark
	src = src[k:]
	for _, group := range []*[]partRef{&r.adds, &r.removes} {
		count, k := binary.Uvarint(src)
		if k <= 0 || count > uint64(len(src)) {
			return errCorrupt
		}
		src = src[k:]
		for i := uint64(0); i < count; i++ {
			id, k1 := binary.Uvarint(src)
			if k1 <= 0 {
				return errCorrupt
			}
			pid, k2 := binary.Uvarint(src[k1:])
			if k2 <= 0 {
				return errCorrupt
			}
			src = src[k1+k2:]
			*group = append(*group, partRef{ID: id, Partition: pid})
		}
	}
	cut, n := binary.Uvarint(src)
	if n <= 0 || cut > math.MaxInt64 {
		return errCorrupt
	}
	size, k := binary.Uvarint(src[n:])
	if k <= 0 || n+k != len(src) || size < seriesFileHeaderSize || size > math.MaxInt64 {
		return errCorrupt
	}
	r.expireBefore, r.seriesBytes = int64(cut), size
	return nil
}

// manifest is the append-only log of committed records. Each record is
// length-prefixed and checksummed; replay stops at the first bad one. One
// record is one atomic commit: a part exists for readers exactly when a
// record naming it is in this log.
type manifest struct {
	path         string
	f            *os.File
	records      int
	live         map[partRef]struct{}
	mu           sync.Mutex
	watermark    uint64 // highest committed WAL sequence
	seriesBytes  uint64
	expireBefore int64
	tornAt       int64 // first incomplete record, or -1
	appendErr    error // a partial append or an uncertain sync requires recovery
}

// Read the visible set without modifying the log. A missing extent or
// unsupported QVP2 version must leave even a compactable manifest intact.
func readManifest(path string) (*manifest, error) {
	m := &manifest{path: path, tornAt: -1}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	m.live = make(map[partRef]struct{})
	var rec manRecord
	off := 0
	for off+8 <= len(data) {
		n := int(binary.LittleEndian.Uint32(data[off:]))
		if off+8+n > len(data) {
			break
		}
		body := data[off+8 : off+8+n]
		if crc32c(body) != binary.LittleEndian.Uint32(data[off+4:]) || rec.decode(body) != nil {
			return nil, &os.PathError{Op: "decode", Path: path, Err: errCorrupt}
		}
		for _, p := range rec.adds {
			m.live[p] = struct{}{}
		}
		for _, p := range rec.removes {
			delete(m.live, p)
		}
		m.watermark = max(m.watermark, rec.watermark)
		m.seriesBytes = max(m.seriesBytes, rec.seriesBytes)
		m.expireBefore = max(m.expireBefore, rec.expireBefore)
		m.records++
		off += 8 + n
	}
	if off < len(data) {
		m.tornAt = int64(off)
	}
	return m, nil
}

func (m *manifest) openAppend() error {
	if err := os.Remove(m.path + ".tmp"); err != nil && !os.IsNotExist(err) {
		return err
	}
	if m.tornAt >= 0 {
		if err := os.Truncate(m.path, m.tornAt); err != nil {
			return err
		}
	}
	if m.records > manifestRewriteAt {
		if err := m.compact(); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(m.path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	m.f = f
	return nil
}

// compact replaces the log with one record that adds the live set.
func (m *manifest) compact() error {
	refs := make([]partRef, 0, len(m.live))
	for r := range m.live {
		refs = append(refs, r)
	}
	slices.SortFunc(refs, func(a, b partRef) int {
		if a.Partition != b.Partition {
			return cmp.Compare(a.Partition, b.Partition)
		}
		return cmp.Compare(a.ID, b.ID)
	})
	tmp := m.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	rec := &manRecord{watermark: m.watermark, adds: refs, expireBefore: m.expireBefore, seriesBytes: m.seriesBytes}
	if _, err = f.Write(manifestFrame(rec)); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, m.path); err != nil {
		return err
	}
	m.records = 1
	return disk.SyncDir(filepath.Dir(m.path))
}

func manifestFrame(rec *manRecord) []byte {
	body := rec.encode(nil)
	buf := make([]byte, 8+len(body))
	binary.LittleEndian.PutUint32(buf, uint32(len(body)))
	binary.LittleEndian.PutUint32(buf[4:], crc32c(body))
	copy(buf[8:], body)
	return buf
}

// 清单是库级 WAL 回收的依据，写入成功必须包含文件同步。
func (m *manifest) append(rec *manRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.appendErr != nil {
		return m.appendErr
	}
	rec.seriesBytes = max(rec.seriesBytes, m.seriesBytes, seriesFileHeaderSize)
	rec.expireBefore = max(rec.expireBefore, m.expireBefore)
	_, m.appendErr = m.f.Write(manifestFrame(rec))
	if m.appendErr == nil {
		m.appendErr = m.f.Sync()
	}
	if m.appendErr != nil {
		return m.appendErr
	}
	m.records++
	m.watermark = max(m.watermark, rec.watermark)
	m.seriesBytes = max(m.seriesBytes, rec.seriesBytes)
	m.expireBefore = max(m.expireBefore, rec.expireBefore)
	return nil
}

// currentWatermark returns the WAL sequence up to which everything is on
// disk. Records that do not flush anything, such as merges and expiry,
// carry it unchanged.
func (m *manifest) currentWatermark() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.watermark
}

func (m *manifest) sync() error {
	if m.f == nil {
		return nil
	}
	return m.f.Sync()
}

func (m *manifest) close() error {
	if m.f == nil {
		return nil
	}
	err := m.f.Close()
	m.f = nil
	return err
}
