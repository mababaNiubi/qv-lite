package wal

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// 共享 WAL 记录帧头（29B，小端，CRC32C 覆盖 byte[8:] 直至载荷结束）：
//
//	n u32(帧长-8) | crc u32 | type=3(1B) | lsn u64 | tableID u32 | schemaRev u32 | ^n u32 | payload
//
// 额外写入 ^n（长度按位取反），防止损坏头伪造长度吞掉后续记录。
const (
	sharedFrameType   = 3
	sharedFrameHeader = FrameHeaderSize + 12 // tableID(4B) + schemaRev(4B) + ^n(4B)
)

// Payload belongs to the caller through append. During recovery it is borrowed
// for the duration of the callback. One frame is one table's atomic batch.
type Record struct {
	TableID, Schema uint32
	LSN             uint64
	Payload         []byte
}

type sharedSpan struct{ first, last uint64 }

type sharedSegment struct {
	first  uint64
	size   int64
	tables map[uint32]sharedSpan
}

func (s *sharedSegment) track(table uint32, lsn uint64) {
	span := s.tables[table]
	if span.first == 0 {
		span.first = lsn
	}
	span.last = lsn
	s.tables[table] = span
}

// blocker returns a table with outstanding work in this segment. Metadata
// scales with table/segment pairs, regardless of the number of small writes.
func (s *sharedSegment) blocker(checkpoints map[uint32]uint64) uint32 {
	var table uint32
	var oldest uint64
	for t, span := range s.tables {
		if span.last > checkpoints[t] && (table == 0 || span.first < oldest) {
			table, oldest = t, span.first
		}
	}
	return table
}

// Shared 为同库各表分配连续 LSN 并跟踪各表检查点。
// 只有所有相关表都覆盖了一个日志段，才推进持久 HEAD 并删除该段。
type Shared struct {
	mu                       sync.Mutex // sequence allocation and segment summaries
	retire                   sync.Mutex // orders durable head changes and close
	barrier                  sync.Mutex // coalesces overlapping sync requests
	log                      *segmentLog
	segments                 []sharedSegment
	checkpoints, latest      map[uint32]uint64
	retained                 atomic.Int64
	headSlot                 int
	buf                      []byte
	err                      error
	closed                   bool
	dirEpoch, syncedDirEpoch uint64
	durableLSN               uint64 // captured tail covered by both file and directory sync, under barrier
}

func (j *Shared) newSegment(first uint64, size int64) {
	j.segments = append(j.segments, sharedSegment{first, size, make(map[uint32]sharedSpan)})
	j.retained.Add(size)
	j.dirEpoch++
}

func (j *Shared) status() error {
	if j.closed {
		return ErrClosed
	}
	return j.err
}

func (j *Shared) Append(records []Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.status(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	first := j.log.nextSeq
	if uint64(len(records)) > math.MaxUint64-first {
		return ErrWALSequence
	}
	total := 0
	for _, r := range records {
		if r.TableID == 0 || r.Schema == 0 || uint64(len(r.Payload)) > math.MaxUint32-(sharedFrameHeader-8) || len(r.Payload) > math.MaxInt-total-sharedFrameHeader {
			return fmt.Errorf("invalid shared WAL record for table %d", r.TableID)
		}
		total += sharedFrameHeader + len(r.Payload)
	}
	buf := slices.Grow(j.buf[:0], total)[:total]
	offset := 0
	for i, r := range records {
		frame := buf[offset : offset+sharedFrameHeader+len(r.Payload)]
		n := uint32(len(frame) - 8)
		binary.LittleEndian.PutUint32(frame, n)
		frame[8] = sharedFrameType
		binary.LittleEndian.PutUint64(frame[9:], first+uint64(i))
		binary.LittleEndian.PutUint32(frame[17:], r.TableID)
		binary.LittleEndian.PutUint32(frame[21:], r.Schema)
		binary.LittleEndian.PutUint32(frame[25:], ^n)
		copy(frame[sharedFrameHeader:], r.Payload)
		binary.LittleEndian.PutUint32(frame[4:], disk.CRC32C(frame[8:]))
		offset += len(frame)
	}
	newSegment := j.log.f == nil || j.log.size >= j.log.maxSize
	if err := j.log.Append(buf, first+uint64(len(records))-1); err != nil {
		j.err = err
		return err
	}
	if newSegment {
		j.newSegment(first, HeaderSize)
	}
	s := &j.segments[len(j.segments)-1]
	for i := range records {
		lsn := first + uint64(i)
		records[i].LSN = lsn
		s.track(records[i].TableID, lsn)
		j.latest[records[i].TableID] = lsn
	}
	j.retained.Add(int64(len(buf)))
	s.size += int64(len(buf))
	// An unusually large client batch must not pin its assembly buffer.
	if len(buf) <= 1<<20 {
		j.buf = buf[:0]
	}
	return nil
}

func (j *Shared) RetainedSize() int64 { return j.retained.Load() }

func (j *Shared) Pressure() (int64, uint32) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for i := range j.segments {
		if table := j.segments[i].blocker(j.checkpoints); table != 0 {
			return j.RetainedSize(), table
		}
	}
	return j.RetainedSize(), 0
}

func (j *Shared) Sync() error {
	return j.SyncThrough(0)
}

// DurableThrough 返回已同时同步数据和目录项的共享日志水位。
func (j *Shared) DurableThrough() uint64 {
	j.barrier.Lock()
	defer j.barrier.Unlock()
	return j.durableLSN
}

// Zero requests a barrier for the current tail. A checkpoint needs only its
// sealed memtable's last LSN, which another table may have already synced.
func (j *Shared) SyncThrough(required uint64) error {
	j.barrier.Lock()
	defer j.barrier.Unlock()
	j.mu.Lock()
	err, epoch, tail := j.status(), j.dirEpoch, j.log.nextSeq-1
	j.mu.Unlock()
	if err != nil {
		return err
	}
	if required > tail {
		return ErrWALSequence
	}
	if required != 0 && required <= j.durableLSN {
		return nil
	}
	if j.log.dirty.Load() || epoch != j.syncedDirEpoch {
		err = j.log.syncFiles(j.log.syncSegments)
		if err == nil && epoch != j.syncedDirEpoch {
			err = disk.SyncDir(j.log.dir)
			if err == nil {
				j.syncedDirEpoch = epoch
			}
		}
	}
	if err != nil {
		j.mu.Lock()
		j.err = err
		j.mu.Unlock()
	} else {
		// An append can rotate after the capture. Claim only the tail for
		// which the captured directory epoch is known to be durable.
		j.durableLSN = tail
	}
	return err
}

// checkpoint is called only after this table's SERIES, data and MANIFEST
// cover through. Database head persistence precedes physical prefix removal.
func (j *Shared) Checkpoint(table uint32, through uint64) error {
	j.retire.Lock()
	defer j.retire.Unlock()
	j.mu.Lock()
	if err := j.status(); err != nil {
		j.mu.Unlock()
		return err
	}
	if table == 0 || through > j.latest[table] {
		j.mu.Unlock()
		return fmt.Errorf("table %d checkpoint %d: %w", table, through, ErrWALSequence)
	}
	j.checkpoints[table] = max(j.checkpoints[table], through)
	cut := 0
	for cut < len(j.segments) && j.segments[cut].blocker(j.checkpoints) == 0 {
		cut++
	}
	if cut == len(j.segments) && cut > 0 {
		active := &j.segments[cut-1]
		if len(active.tables) > 0 && active.size >= min(int64(CoveredRotateSize), j.log.maxSize) {
			j.log.mu.Lock()
			err := j.log.rotateLocked()
			j.log.mu.Unlock()
			if err != nil {
				j.err = err
				j.mu.Unlock()
				return err
			}
			j.newSegment(j.log.nextSeq, HeaderSize)
		} else {
			cut--
		}
	}
	if cut == 0 {
		j.mu.Unlock()
		return nil
	}
	first := j.segments[cut].first
	j.mu.Unlock()

	// Persist the successor before making it the recovery root. The prefix
	// is already durable in the table checkpoints and can be discarded.
	err := j.syncHeadSegment(first)
	if err == nil {
		err = j.persistHead(first)
	}
	if err == nil {
		j.log.retire(first - 1)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err != nil {
		j.err = err
		return err
	}
	for i := range j.segments[:cut] {
		j.retained.Add(-j.segments[i].size)
	}
	clear(j.segments[:cut])
	j.segments = j.segments[cut:]
	return nil
}

func (j *Shared) Close() error {
	j.retire.Lock()
	defer j.retire.Unlock()
	j.barrier.Lock()
	defer j.barrier.Unlock()
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	return j.log.Close()
}

// SetSegmentBytes 在下一次追加时应用新的段大小。
func (j *Shared) SetSegmentBytes(n int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.log.mu.Lock()
	j.log.maxSize = n
	j.log.mu.Unlock()
}
