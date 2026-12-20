// Package wal 管理命名库的日志段、校验、同步和回收。
// 调用方负责解释记录载荷，并在持久检查点完成后报告回收水位。
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// WAL 段文件头（20B，小端，CRC32C；文件名 = 20 位首帧 LSN + ".wal"）：
//
//	"QVW2"(4B) | version=1(1B) | flags=0(1B) | reserved(2B) | firstLSN u64(8B) | 前16B CRC(4B)
const (
	walMagic        = "QVW2"
	walVersion      = 1
	HeaderSize      = 20 // magic(4) + version(1) + flags(1) + reserved(2) + firstLSN(8) + crc(4)
	FrameHeaderSize = 17 // length(4) + crc32c(4) + type(1) + lsn(8)

	DefaultSegmentBytes = 64 << 20
	// CoveredRotateSize 达到该大小且已被所有表检查点覆盖的当前段会在检查点时轮转回收。
	CoveredRotateSize = 256 << 10
)

var ErrClosed = errors.New("tsdbv2: database is closed")
var ErrFrameTooLarge = errors.New("tsdbv2: WAL frame exceeds recovery budget")

func SegmentName(seq uint64) string { return fmt.Sprintf("%020d.wal", seq) }

type walSegment struct {
	name   string
	maxSeq uint64 // 本段最高帧 LSN；空段为 0
}

// segmentLog 保存编号并带校验的追加帧。当前段可写，其余段供同步和回放使用。
// 表提交后提供检查点，已被水位完整覆盖的旧段才具备回收条件。
// 锁顺序：同步、回收和关闭先拿 syncMu 再拿 mu；追加只拿 mu。
type segmentLog struct {
	syncMu        sync.Mutex // 分组同步、段回收与关闭先于 mu 获取
	mu            sync.Mutex // 保护段列表与写入句柄（后台回收与前台追加并发）
	dir           string
	maxSize       int64
	f             *os.File
	syncing       *os.File // 轮转发生时，由正在同步它的协程负责最终 Close
	size          int64
	nextSeq       uint64       // 下一帧待分配 LSN
	syncedThrough uint64       // 最近一次成功 Sync 覆盖的最高 LSN
	segments      []walSegment // 最老在前；最后一段为当前追加段
	undone        []walSegment // 已退休但暂时删不掉（例如仍被占用）的段，留待下次重试
	dirty         atomic.Bool
}

// Append 一次写入一批连续帧。若在此发生轮转，nextSeq 为新段名，lastSeq 用作回收水位。
func (w *segmentLog) Append(frames []byte, lastSeq uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil || w.size >= w.maxSize {
		if err := w.rotateLocked(); err != nil {
			return err
		}
	}
	n, err := w.f.Write(frames)
	w.size += int64(n)
	if err != nil {
		return err
	}
	w.segments[len(w.segments)-1].maxSeq = lastSeq
	w.nextSeq = lastSeq + 1
	w.dirty.Store(true)
	return nil
}

func (w *segmentLog) rotateLocked() error {
	previous := w.f
	if err := w.create(w.nextSeq); err != nil {
		return err
	}
	if previous != nil && previous != w.syncing {
		return previous.Close()
	}
	return nil
}

func (w *segmentLog) create(seq uint64) error {
	name := SegmentName(seq)
	path := filepath.Join(w.dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	var hdr [HeaderSize]byte
	copy(hdr[:4], walMagic)
	hdr[4] = walVersion
	binary.LittleEndian.PutUint64(hdr[8:], seq)
	binary.LittleEndian.PutUint32(hdr[16:], disk.CRC32C(hdr[:16]))
	n, err := f.Write(hdr[:])
	if err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	w.f, w.size = f, int64(n)
	w.segments = append(w.segments, walSegment{name: name})
	return nil
}

// retire 只收回 HEAD 之前的已关闭段。库级检查点已处理轮转和持久化，
// 这里不再决定水位。删除在锁外执行，暂时被占用的文件留到下次重试。
func (w *segmentLog) retire(watermark uint64) {
	w.syncMu.Lock()
	w.mu.Lock()
	i := 0
	for i < len(w.segments)-1 && w.segments[i].maxSeq <= watermark {
		i++
	}
	doomed := append(w.undone, w.segments[:i]...)
	w.undone = nil
	w.segments = append(w.segments[:0], w.segments[i:]...)
	w.mu.Unlock()
	w.syncMu.Unlock()

	keep := doomed[:0]
	for _, seg := range doomed {
		if err := os.Remove(filepath.Join(w.dir, seg.name)); err != nil && !os.IsNotExist(err) {
			keep = append(keep, seg)
		}
	}
	w.mu.Lock()
	w.undone = append(w.undone, keep...)
	w.mu.Unlock()
}

func (w *segmentLog) Close() error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}
