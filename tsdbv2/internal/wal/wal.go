// Package wal 管理独立表与命名库的日志段、校验、同步和回收。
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

const (
	walMagic            = "QVW2"
	walVersion          = 1
	HeaderSize          = 20 // magic, version, flags, reserved, first sequence, crc
	FrameHeaderSize     = 17 // length, crc32c, type, sequence
	LegacyFloatFrame    = 1  // runs of a series' rows, each with a time block and a value block
	DefaultSegmentBytes = 64 << 20
	// coveredRotateSize is the size from which a fully committed open
	// segment is rotated and reclaimed by the same checkpoint.
	CoveredRotateSize = 256 << 10
)

var ErrClosed = errors.New("tsdbv2: database is closed")
var ErrFrameTooLarge = errors.New("tsdbv2: WAL frame exceeds recovery budget")

func SegmentName(seq uint64) string { return fmt.Sprintf("%020d.wal", seq) }

type walSegment struct {
	name   string
	maxSeq uint64 // highest frame sequence in the segment, 0 when empty
}

// Log 保存编号并带校验的追加帧。当前文件可写，其他文件供同步和回放使用。
// 表提交后提供检查点，已被水位完整覆盖的旧文件才具备回收条件。
// 同步、回收和关闭先获取 syncMu 再获取 mu，追加只使用 mu。
type Log struct {
	syncMu        sync.Mutex // acquired before mu by group sync, segment retirement and close
	mu            sync.Mutex // the flush goroutine retires segments while writers append
	dir           string
	maxSize       int64
	f             *os.File
	syncing       *os.File // an active sync owns this writer if it rotates
	size          int64
	nextSeq       uint64       // first unwritten frame, also the start of the next worker hand-off
	syncedThrough uint64       // highest frame covered by a successful WAL sync
	segments      []walSegment // oldest first; the last one is open for append
	undone        []walSegment // retired segments whose file could not be removed yet
	dirty         atomic.Bool
}

// Tail 返回最后一次成功追加的记录序号。
func (w *Log) Tail() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextSeq - 1
}

func (w *Log) Dirty() bool { return w.dirty.Load() }

// SetSegmentBytes 调整下一次追加时使用的轮转阈值。
func (w *Log) SetSegmentBytes(bytes int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.maxSize = bytes
}

// State 返回当前文件路径、日志段数和已同步水位。
func (w *Log) State() (active string, segments int, synced uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f != nil {
		active = w.f.Name()
	}
	return active, len(w.segments), w.syncedThrough
}

// The worker hands over contiguous frames in one write. nextSeq names the
// segment if it rotates here; lastSeq is the watermark for retiring it.
func (w *Log) Append(frames []byte, lastSeq uint64) error {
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

func (w *Log) rotateLocked() error {
	previous := w.f
	if err := w.create(w.nextSeq); err != nil {
		return err
	}
	if previous != nil && previous != w.syncing {
		return previous.Close()
	}
	return nil
}

func (w *Log) create(seq uint64) error {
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

// truncateBefore deletes every closed segment whose frames are all at or
// below the watermark. The open segment is kept: on Windows a file cannot be
// deleted while it is open for writing.
//
// Retiring is done under the lock; deleting is done outside it, because a
// removal can take milliseconds on Windows and the data is already committed
// in parts. A segment that cannot be removed now, for instance because
// another process holds it, stays on the list and the next commit tries
// again; that must not fail the commit.
func (w *Log) Retire(watermark uint64) error {
	w.syncMu.Lock()
	w.mu.Lock()
	if n := len(w.segments); n > 0 {
		last := w.segments[n-1]
		if last.maxSeq != 0 && last.maxSeq <= watermark && w.size >= CoveredRotateSize {
			if err := w.rotateLocked(); err != nil {
				w.mu.Unlock()
				w.syncMu.Unlock()
				return err
			}
		}
	}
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
	return nil
}

func (w *Log) Close() error {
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
