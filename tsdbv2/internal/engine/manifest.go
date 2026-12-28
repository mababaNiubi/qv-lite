package engine

import (
	"cmp"
	"encoding/binary"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

// 本文件实现表级提交账本 MANIFEST（每张表一份，决定哪些 part 正式生效）。
//
// 生命周期与关键不变量：
//   - 打开先调 readManifest（只读扫描重建 live/watermark/expireBefore/seriesBytes，不改盘，
//     防止后续发现缺失 part 或未知 QVP2 版本时误改写原现场）。
//   - 全部校验通过后再调 openAppend：清理 .tmp、截断半截尾记录 tornAt、超过 manifestRewriteAt(1024) 条时
//     原子重写压缩为 1 条记录，最后以 O_APPEND 打开供运行期追加。
//   - 一条记录代表一次原子提交（刷盘 / 合并 / 过期）；append 必须同步 fsync 成功，它也是库级 WAL 回收的唯一依据。
//   - 若 append 中途失败（appendErr != nil），后续追加全部快速失败，必须重启恢复。
//
// 文件格式（小端，CRC32C）：
//
//	每条记录：[正文长度 u32(4B)] [正文 CRC u32(4B)] [正文]
//	正文（全 uvarint）：
//	  watermark | addsCount | (partID, partition, seq)* | removesCount | (partID, partition)*
//	  | expireBefore | seriesBytes

const manifestRewriteAt = 1024

// partRef 逻辑标识一个 part（与它所在的物理归档文件解耦）。
type partRef = archive.Ref

// partEntry 记录新增 part 的逻辑编号及其单调顺序号 Seq（异步合并后按 Seq 降序判新旧，避免大 ID 覆盖新区）。
type partEntry struct {
	Ref partRef
	Seq uint64
}

// manRecord 描述一次原子提交：新增/退休的 part 集合、已落盘的最高共享 WAL 水位、过期线与 SERIES 持久长度。
type manRecord struct {
	watermark    uint64
	adds         []partEntry
	removes      []partRef
	expireBefore int64  // 单调不减的过期下界，每条记录都携带
	seriesBytes  uint64 // 检查点时刻 SERIES 文件必须达到的最小字节长度
}

func (r *manRecord) encode(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, r.watermark)
	dst = binary.AppendUvarint(dst, uint64(len(r.adds)))
	for _, e := range r.adds {
		dst = binary.AppendUvarint(dst, e.Ref.ID)
		dst = binary.AppendUvarint(dst, e.Ref.Partition)
		dst = binary.AppendUvarint(dst, e.Seq)
	}
	dst = binary.AppendUvarint(dst, uint64(len(r.removes)))
	for _, p := range r.removes {
		dst = binary.AppendUvarint(dst, p.ID)
		dst = binary.AppendUvarint(dst, p.Partition)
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
	addsCount, k := binary.Uvarint(src)
	if k <= 0 || addsCount > uint64(len(src)) {
		return errCorrupt
	}
	src = src[k:]
	for i := uint64(0); i < addsCount; i++ {
		id, k1 := binary.Uvarint(src)
		if k1 <= 0 {
			return errCorrupt
		}
		pid, k2 := binary.Uvarint(src[k1:])
		if k2 <= 0 {
			return errCorrupt
		}
		seq, k3 := binary.Uvarint(src[k1+k2:])
		if k3 <= 0 {
			return errCorrupt
		}
		src = src[k1+k2+k3:]
		r.adds = append(r.adds, partEntry{Ref: partRef{ID: id, Partition: pid}, Seq: seq})
	}
	remCount, k := binary.Uvarint(src)
	if k <= 0 || remCount > uint64(len(src)) {
		return errCorrupt
	}
	src = src[k:]
	for i := uint64(0); i < remCount; i++ {
		id, k1 := binary.Uvarint(src)
		if k1 <= 0 {
			return errCorrupt
		}
		pid, k2 := binary.Uvarint(src[k1:])
		if k2 <= 0 {
			return errCorrupt
		}
		src = src[k1+k2:]
		r.removes = append(r.removes, partRef{ID: id, Partition: pid})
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

type manifestFile interface {
	io.WriteCloser
	Sync() error
}

// manifest 维护表的追加式提交账本。
type manifest struct {
	path         string
	f            manifestFile
	records      int
	live         map[partRef]uint64 // partRef -> 逻辑顺序号 Seq
	mu           sync.Mutex
	watermark    uint64 // 已持久化提交的最高共享 WAL LSN
	maxSeq       uint64 // 已分配/已恢复的最高 part 逻辑顺序号
	seriesBytes  uint64
	expireBefore int64
	tornAt       int64 // 末尾半条记录的起始偏移；无截断时为 -1
	appendErr    error // 一旦出现部分写入或同步结果不确定，后续追加一律拒绝
}

func (m *manifest) liveRefs() map[partRef]struct{} {
	out := make(map[partRef]struct{}, len(m.live))
	for ref := range m.live {
		out[ref] = struct{}{}
	}
	return out
}

func (m *manifest) nextPartSeq() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.maxSeq++
	return m.maxSeq
}

// readManifest 只读解析 MANIFEST，不修改文件（防止发现缺区或版本冲突时破坏原账本）。
func readManifest(path string) (*manifest, error) {
	m := &manifest{path: path, tornAt: -1}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	m.live = make(map[partRef]uint64)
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
		for _, e := range rec.adds {
			m.live[e.Ref] = e.Seq
			m.maxSeq = max(m.maxSeq, e.Seq)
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

// compact 把当前所有生效 part、顺序号、水位、过期线与 SERIES 长度重写为单条记录，原子替换原 MANIFEST。
func (m *manifest) compact() error {
	entries := make([]partEntry, 0, len(m.live))
	for r, seq := range m.live {
		entries = append(entries, partEntry{Ref: r, Seq: seq})
	}
	slices.SortFunc(entries, func(a, b partEntry) int {
		if a.Ref.Partition != b.Ref.Partition {
			return cmp.Compare(a.Ref.Partition, b.Ref.Partition)
		}
		return cmp.Compare(a.Ref.ID, b.Ref.ID)
	})
	tmp := m.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	rec := &manRecord{watermark: m.watermark, adds: entries, expireBefore: m.expireBefore, seriesBytes: m.seriesBytes}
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

// append 同步追加一条提交记录。清单是库级 WAL 回收依据，返回 nil 必须包含 fsync 成功。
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
	for _, e := range rec.adds {
		m.maxSeq = max(m.maxSeq, e.Seq)
	}
	m.watermark = max(m.watermark, rec.watermark)
	m.seriesBytes = max(m.seriesBytes, rec.seriesBytes)
	m.expireBefore = max(m.expireBefore, rec.expireBefore)
	return nil
}

// currentWatermark 返回已落盘数据覆盖的最高 WAL LSN；合并、过期等不刷盘的提交原样携带该值。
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
