package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// HEAD 文件由两个交替的 16B 槽组成（小端，CRC32C），记录共享 WAL 的回收起点 firstLSN：
//
//	槽布局："QJH1"(4B) | firstLSN u64(8B) | 前12B CRC(4B)
//
// 每次更新只写入并同步非当前槽，即使撕裂写也能保留上一份可恢复的起点。
const sharedHeadSlot = 16

func (j *Shared) syncHeadSegment(first uint64) error {
	f, err := os.OpenFile(filepath.Join(j.log.dir, SegmentName(first)), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = f.Sync()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = disk.SyncDir(j.log.dir)
	}
	return err
}

func readSharedHead(dir string) (uint64, int, error) {
	f, err := os.Open(filepath.Join(dir, "HEAD"))
	if errors.Is(err, os.ErrNotExist) {
		return 1, -1, nil
	}
	if err != nil {
		return 0, -1, err
	}
	defer f.Close()
	var buf [2*sharedHeadSlot + 1]byte
	n, err := io.ReadFull(f, buf[:])
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return 0, -1, err
	}
	if n == len(buf) {
		return 0, -1, disk.ErrCorrupt
	}
	b := buf[:n]
	var first uint64
	slot := -1
	for i := 0; i+sharedHeadSlot <= len(b); i += sharedHeadSlot {
		s := b[i : i+sharedHeadSlot]
		if string(s[:4]) == "QJH1" && binary.LittleEndian.Uint32(s[12:]) == disk.CRC32C(s[:12]) {
			n := binary.LittleEndian.Uint64(s[4:])
			if n > first {
				first, slot = n, i/sharedHeadSlot
			}
		}
	}
	if slot >= 0 {
		return first, slot, nil
	}
	// 首次创建 HEAD 时可能在写完完整槽前崩溃；此时历史必须从 LSN=1 开始。
	if len(b) < sharedHeadSlot {
		return 1, -1, nil
	}
	return 0, -1, fmt.Errorf("invalid shared WAL HEAD: %w", disk.ErrCorrupt)
}

func (j *Shared) persistHead(first uint64) error {
	slot := (j.headSlot + 1) % 2
	var b [sharedHeadSlot]byte
	copy(b[:4], "QJH1")
	binary.LittleEndian.PutUint64(b[4:], first)
	binary.LittleEndian.PutUint32(b[12:], disk.CRC32C(b[:12]))
	f, err := os.OpenFile(filepath.Join(j.log.dir, "HEAD"), os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	if _, err = f.WriteAt(b[:], int64(slot*sharedHeadSlot)); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil && j.headSlot < 0 {
		err = disk.SyncDir(j.log.dir)
	}
	if err == nil {
		j.headSlot = slot
	}
	return err
}

// OpenShared 打开并校验库级共享 WAL。checkpoints 必须包含全部已登记表（含无检查点的冷表）。
// 新建空目录在首次写入前不会提前创建段文件。
func OpenShared(dir string, maxSize int64, checkpoints map[uint32]uint64, replay func(Record) error) (*Shared, error) {
	return OpenSharedLimited(dir, maxSize, checkpoints, nil, replay)
}

// OpenSharedLimited streams CRC verification above a table's payload limit.
// The callback gets a section of the immutable log instead of a full copy.
func OpenSharedLimited(dir string, maxSize int64, checkpoints map[uint32]uint64, limits map[uint32]int64, replay func(Record) error) (*Shared, error) {
	if maxSize <= 0 {
		maxSize = DefaultSegmentBytes
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	if err := disk.SyncDir(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	first, slot, err := readSharedHead(dir)
	if err != nil {
		return nil, err
	}
	j := &Shared{replayLimits: limits, log: &segmentLog{dir: dir, maxSize: maxSize, nextSeq: first}, headSlot: slot, checkpoints: make(map[uint32]uint64), latest: make(map[uint32]uint64)}
	for t, seq := range checkpoints {
		j.checkpoints[t], j.latest[t] = seq, seq
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names, obsolete []string
	for _, entry := range entries {
		if !IsSegmentName(entry.Name()) {
			continue
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("invalid WAL entry %s", entry.Name())
		}
		if entry.Name() < SegmentName(first) {
			obsolete = append(obsolete, entry.Name())
		} else {
			names = append(names, entry.Name())
		}
	}
	if len(names) == 0 && first > 1 {
		return nil, fmt.Errorf("missing WAL head segment %d: %w", first, ErrWALSequence)
	}
	var scratch []byte
	var truncatePath string
	var truncateTo int64
	for i, name := range names {
		if name != SegmentName(j.log.nextSeq) {
			return nil, fmt.Errorf("expected %s, found %s: %w", SegmentName(j.log.nextSeq), name, ErrWALSequence)
		}
		path := filepath.Join(dir, name)
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		var good int64
		if err == nil {
			good, err = j.scanSegment(f, info.Size(), &scratch, replay)
		}
		closeErr := f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if good < info.Size() || good == 0 {
			if i != len(names)-1 {
				return nil, fmt.Errorf("interior torn WAL segment %s: %w", name, disk.ErrCorrupt)
			}
			truncatePath, truncateTo = path, good
		}
	}
	for table, seq := range checkpoints {
		if seq >= j.log.nextSeq {
			return nil, fmt.Errorf("table %d checkpoint %d exceeds journal tail: %w", table, seq, ErrWALSequence)
		}
	}
	if truncatePath != "" {
		if truncateTo == 0 {
			// 原地重写头段文件，保留目录项以维护仍指向该段的持久 HEAD。
			hdr := make([]byte, HeaderSize)
			copy(hdr, walMagic)
			hdr[4] = walVersion
			binary.LittleEndian.PutUint64(hdr[8:], j.log.nextSeq)
			binary.LittleEndian.PutUint32(hdr[16:], disk.CRC32C(hdr[:16]))
			if err := os.WriteFile(truncatePath, hdr, 0644); err != nil {
				return nil, err
			}
			j.newSegment(j.log.nextSeq, HeaderSize)
			j.log.segments = append(j.log.segments, walSegment{name: filepath.Base(truncatePath)})
		} else if err := os.Truncate(truncatePath, truncateTo); err != nil {
			return nil, err
		}
	}
	if len(j.segments) > 0 {
		active := j.segments[len(j.segments)-1]
		j.log.size = active.size
		j.log.f, err = os.OpenFile(filepath.Join(dir, SegmentName(active.first)), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return nil, err
		}
		j.log.dirty.Store(true) // 重开时尚未同步的末尾字节可能仅存在于操作系统缓存中
	}
	for _, name := range obsolete {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			j.log.undone = append(j.log.undone, walSegment{name: name})
		}
	}
	return j, nil
}

func (j *Shared) scanSegment(f *os.File, size int64, scratch *[]byte, replay func(Record) error) (int64, error) {
	if size < HeaderSize {
		return 0, nil
	}
	r := bufio.NewReader(f)
	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, err
	}
	le := binary.LittleEndian
	if le.Uint32(hdr[16:]) != disk.CRC32C(hdr[:16]) {
		return 0, disk.ErrCorrupt
	}
	if string(hdr[:4]) != walMagic || hdr[4] != walVersion {
		return 0, ErrUnsupportedWALFormat
	}
	if le.Uint64(hdr[8:]) != j.log.nextSeq {
		return 0, ErrWALSequence
	}
	first := j.log.nextSeq
	j.newSegment(first, HeaderSize)
	s := &j.segments[len(j.segments)-1]
	var head [sharedFrameHeader]byte
	var last uint64
	for size-s.size >= sharedFrameHeader {
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return 0, err
		}
		n := le.Uint32(head[:])
		if head[8] != sharedFrameType {
			return 0, ErrUnsupportedWALFormat
		}
		if n != ^le.Uint32(head[25:]) || n < sharedFrameHeader-8 {
			return 0, disk.ErrCorrupt
		}
		if int64(n)+8 > size-s.size {
			break
		}
		length := int64(n) - (sharedFrameHeader - 8)
		if length > math.MaxInt {
			return 0, disk.ErrCorrupt
		}
		rec := Record{LSN: le.Uint64(head[9:]), TableID: le.Uint32(head[17:]), Schema: le.Uint32(head[21:])}
		crc := disk.CRC32C(head[8:])
		if limit := j.replayLimits[rec.TableID]; limit > 0 && length > limit {
			*scratch = nil // release the normal payload buffer before bounded fallback
			rec.Large = io.NewSectionReader(f, s.size+sharedFrameHeader, length)
			for left := length; left > 0; {
				n := int(min(left, int64(r.Size())))
				piece, err := r.Peek(n)
				if err != nil {
					return 0, err
				}
				crc = disk.ExtendCRC32C(crc, piece)
				_, _ = r.Discard(n)
				left -= int64(n)
			}
		} else {
			if limit == 0 {
				*scratch = slices.Grow((*scratch)[:0], int(length))
			} else if length > int64(cap(*scratch)) {
				*scratch = make([]byte, int(length))
			}
			rec.Payload = (*scratch)[:int(length)]
			if _, err := io.ReadFull(r, rec.Payload); err != nil {
				return 0, err
			}
			crc = disk.ExtendCRC32C(crc, rec.Payload)
		}
		if crc != le.Uint32(head[4:]) {
			return 0, disk.ErrCorrupt
		}
		if rec.LSN != j.log.nextSeq || rec.LSN == math.MaxUint64 {
			return 0, ErrWALSequence
		}
		through, known := j.checkpoints[rec.TableID]
		if !known || rec.TableID == 0 || rec.Schema == 0 {
			return 0, fmt.Errorf("invalid WAL table %d schema %d", rec.TableID, rec.Schema)
		}
		if rec.LSN > through {
			if replay == nil {
				return 0, fmt.Errorf("no replay target for table %d LSN %d", rec.TableID, rec.LSN)
			}
			if err := replay(rec); err != nil {
				return 0, err
			}
		}
		last = rec.LSN
		j.log.nextSeq++
		s.track(rec.TableID, rec.LSN)
		j.latest[rec.TableID] = max(j.latest[rec.TableID], rec.LSN)
		s.size += int64(n) + 8
		j.retained.Add(int64(n) + 8)
	}
	j.log.segments = append(j.log.segments, walSegment{name: SegmentName(first), maxSeq: last})
	return s.size, nil
}

// Replay 在启动写线程前重读已校验的日志。使用独立的扫描状态，
// 不改动活动段、回收水位和保留字节。回调只能提交表检查点，不能回收段。
func (j *Shared) Replay(visit func(Record) error) error {
	if len(j.segments) == 0 {
		return nil
	}
	scan := Shared{replayLimits: j.replayLimits, log: &segmentLog{nextSeq: j.segments[0].first}, checkpoints: j.checkpoints, latest: make(map[uint32]uint64)}
	var scratch []byte
	for _, seg := range j.segments {
		path := filepath.Join(j.log.dir, SegmentName(seg.first))
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		n, err := scan.scanSegment(f, seg.size, &scratch, visit)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if n != seg.size {
			return disk.ErrCorrupt
		}
	}
	if scan.log.nextSeq != j.log.nextSeq {
		return ErrWALSequence
	}
	return nil
}
