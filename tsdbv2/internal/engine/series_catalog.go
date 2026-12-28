package engine

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
)

// 本文件维护单张表的序列目录（tag ↔ sid）及其持久化文件 SERIES（兼作该表的进程独占锁）。
//
// 生命周期与关键不变量：
//   - 建表时由 initTableFiles 写入 16B 文件头；打开时 openSeriesCatalog 校验 tableID 与 MANIFEST 要求的最小字节前缀 required，
//     并截断末尾半条未写完的记录。
//   - 运行期只增不改：sid 从 0 严格连续递增（同时等于当前序列总数）；
//     热路径查 1024 槽起跳的无锁直映缓存（冲突回退查 256 分片 RWMutex map），超过 1/4 负载时扩容重建缓存（上限 2^26 槽）。
//   - 新建序列先暂存 pending，必须在 MANIFEST 检查点提交前调 flushPending + sync 落盘，
//     保证共享 WAL 旧段回收后仍能通过 sid 还原 tag 名。
//
// SERIES 文件格式（小端，CRC32C）：
//
//	[16B 文件头: "\x00\x00\x00\x00QVS1"(8B) | tableID u32(4B) | 前12B CRC(4B)]
//	[记录 1][记录 2]...
//
//	每条记录：
//	  [正文长度 u32(4B) = 4+len(tag)] [正文 CRC u32(4B)] [sid u32(4B)] [tag 字节]
const (
	seriesFileMagic      = "\x00\x00\x00\x00QVS1"
	seriesFileHeaderSize = 16
	maxSeriesName        = math.MaxUint32 - 4 // 记录长度包含 4 字节序列 ID
	seriesCatalogShards  = 256
)

var hashSeed = maphash.MakeSeed()

func hashTag(s string) uint64 { return maphash.String(hashSeed, s) }

// initTableFiles 只在 TABLES 新分配的目录内初始化 data/、SERIES 和空 MANIFEST。
// 重开时缺失任意一项都会报错，绝不把旧表误当空表重建。
func initTableFiles(dir string, id uint32) error {
	if err := os.Mkdir(filepath.Join(dir, "data"), 0755); err != nil {
		return err
	}
	header := binary.LittleEndian.AppendUint32([]byte(seriesFileMagic), id)
	header = binary.LittleEndian.AppendUint32(header, crc32c(header))
	if err := os.WriteFile(filepath.Join(dir, "SERIES"), header, 0644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "MANIFEST"), nil, 0644)
}

func seriesHeaderOffset(data []byte, id uint32) (int, error) {
	if len(data) < seriesFileHeaderSize || string(data[:8]) != seriesFileMagic ||
		binary.LittleEndian.Uint32(data[8:]) != id ||
		binary.LittleEndian.Uint32(data[12:]) != crc32c(data[:12]) {
		return 0, fmt.Errorf("SERIES header for table %d: %w", id, errCorrupt)
	}
	return seriesFileHeaderSize, nil
}

// series 表示表内一条具名序列。除末值缓存和当前内存缓冲指针外，创建后不可变。
type series struct {
	memtable.Series
	last committedCache
}

func newSeries(id uint32, tag string) *series {
	return &series{Series: memtable.Series{ID: id, Tag: tag}}
}

type seriesCatalogShard struct {
	sync.RWMutex
	m map[string]*series
}

// seriesCache 是分片 map 前的无锁直映探测表；哈希冲突直接回退查分片。
type seriesCache struct {
	slot []atomic.Pointer[series]
	mask uint64
}

// seriesCatalog 维护表内 tag → sid 映射，并负责追加持久化 SERIES 文件。
type seriesCatalog struct {
	shards    []seriesCatalogShard
	cache     atomic.Pointer[seriesCache]
	nextID    atomic.Uint32
	f         *os.File
	mu        sync.Mutex
	pending   []byte // 尚未 Write 给操作系统的序列记录
	dirty     bool   // 上次 fsync 后是否写入过新记录
	fileBytes uint64 // 已交由操作系统接收的 SERIES 字节前缀长度
}

func newSeriesCache(size int) *seriesCache {
	return &seriesCache{slot: make([]atomic.Pointer[series], size), mask: uint64(size - 1)}
}

func encodeSeriesRecord(dst []byte, id uint32, tag string) []byte {
	off := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(4+len(tag)))
	dst = binary.LittleEndian.AppendUint32(dst, 0) // 正文 CRC 占位
	dst = binary.LittleEndian.AppendUint32(dst, id)
	dst = append(dst, tag...)
	binary.LittleEndian.PutUint32(dst[off+4:], crc32c(dst[off+8:]))
	return dst
}

func openSeriesCatalog(path string, tableID uint32, required uint64) (*seriesCatalog, error) {
	c := &seriesCatalog{shards: make([]seriesCatalogShard, seriesCatalogShards)}
	for i := range c.shards {
		c.shards[i].m = make(map[string]*series)
	}
	c.cache.Store(newSeriesCache(1024))
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if uint64(len(data)) < required {
		return nil, errCorrupt
	}
	off, err := seriesHeaderOffset(data, tableID)
	if err != nil {
		return nil, err
	}
	for off+8 <= len(data) {
		length := binary.LittleEndian.Uint32(data[off:])
		if length < 4 {
			return nil, errCorrupt
		}
		if uint64(length) > uint64(len(data)-off-8) {
			break
		}
		n := int(length)
		body := data[off+8 : off+8+n]
		if crc32c(body) != binary.LittleEndian.Uint32(data[off+4:]) {
			return nil, errCorrupt
		}
		id := binary.LittleEndian.Uint32(body[:4])
		s := newSeries(id, string(body[4:]))
		sh := &c.shards[hashTag(s.Tag)&(seriesCatalogShards-1)]
		if id != c.nextID.Load() || sh.m[s.Tag] != nil ||
			(uint64(off) < required && required < uint64(off+8+n)) {
			return nil, errCorrupt
		}
		sh.m[s.Tag] = s
		if id >= c.nextID.Load() {
			c.nextID.Store(id + 1)
		}
		off += 8 + n
	}
	if uint64(off) < required {
		return nil, errCorrupt
	}
	c.fileBytes = uint64(off)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if off < len(data) {
		// 丢弃末尾半条记录，避免后续追加紧跟在残骸后面。
		if err := f.Truncate(int64(off)); err != nil {
			f.Close()
			return nil, err
		}
	}
	if _, err := f.Seek(int64(off), io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	c.f = f
	c.rebuildCache()
	return c, nil
}

// resolve 返回 tag 对应的序列，不存在则返回 nil。
func (c *seriesCatalog) resolve(tag string) *series {
	h := hashTag(tag)
	t := c.cache.Load()
	if s := t.slot[h&t.mask].Load(); s != nil && s.Tag == tag {
		return s
	}
	sh := &c.shards[h&(seriesCatalogShards-1)]
	sh.RLock()
	s := sh.m[tag]
	sh.RUnlock()
	if s != nil {
		t.slot[h&t.mask].CompareAndSwap(nil, s)
	}
	return s
}

// create 创建新序列并暂存到 pending，等刷盘前统一写出同步。
func (c *seriesCatalog) create(tag string) *series {
	h := hashTag(tag)
	sh := &c.shards[h&(seriesCatalogShards-1)]
	sh.Lock()
	if s, ok := sh.m[tag]; ok {
		sh.Unlock()
		return s
	}
	// Publish an ID only after its record is part of the contiguous pending prefix.
	c.mu.Lock()
	s := newSeries(c.nextID.Add(1)-1, tag)
	c.pending = encodeSeriesRecord(c.pending, s.ID, tag)
	c.mu.Unlock()
	sh.m[tag] = s
	sh.Unlock()

	t := c.cache.Load()
	t.slot[h&t.mask].CompareAndSwap(nil, s)
	// ID 连续递增，nextID 即序列数；保持约 4 倍槽位以降低探测冲突。
	if int(c.nextID.Load()) > len(t.slot)/4 {
		c.rebuildCache()
	}
	return s
}

func (c *seriesCatalog) rebuildCache() {
	size := 1024
	for size < 4*int(c.nextID.Load()) && size < 1<<26 {
		size *= 2
	}
	next := newSeriesCache(size)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.RLock()
		for _, s := range sh.m {
			next.slot[hashTag(s.Tag)&next.mask].Store(s)
		}
		sh.RUnlock()
	}
	c.cache.Store(next)
}

// persist snapshots the durable catalog prefix for both flush and large declarations.
func (c *seriesCatalog) persist() (uint32, uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.flushPendingLocked(); err != nil {
		return 0, 0, err
	}
	if err := c.syncLocked(); err != nil {
		return 0, 0, err
	}
	return c.nextID.Load(), c.fileBytes, nil
}

func (c *seriesCatalog) flushPendingLocked() error {
	if len(c.pending) == 0 {
		return nil
	}
	n, err := c.f.Write(c.pending)
	c.fileBytes += uint64(n)
	c.pending = c.pending[:0]
	c.dirty = true
	return err
}

func (c *seriesCatalog) sync() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.syncLocked()
}

func (c *seriesCatalog) syncLocked() error {
	if !c.dirty {
		return nil
	}
	if err := c.f.Sync(); err != nil {
		return err
	}
	c.dirty = false
	return nil
}

// byID 返回按 ID 索引的全量序列映射（仅恢复/补声明时使用）。
func (c *seriesCatalog) byID() map[uint32]*series {
	m := make(map[uint32]*series, c.nextID.Load())
	for i := range c.shards {
		sh := &c.shards[i]
		sh.RLock()
		for _, s := range sh.m {
			m[s.ID] = s
		}
		sh.RUnlock()
	}
	return m
}

func (c *seriesCatalog) count() int {
	n := 0
	for i := range c.shards {
		c.shards[i].RLock()
		n += len(c.shards[i].m)
		c.shards[i].RUnlock()
	}
	return n
}

func (c *seriesCatalog) close() error {
	if c.f == nil {
		return nil
	}
	err := c.f.Close()
	c.f = nil
	return err
}
