package wal

import (
	"encoding/binary"
	"fmt"
	"io"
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
	sharedFrameType       = 3
	sharedFrameHeader     = FrameHeaderSize + 12 // tableID(4B) + schemaRev(4B) + ^n(4B)
	SharedFrameHeaderSize = sharedFrameHeader
)

// Record 是一条属于单张表的原子共享 WAL 记录。
// Payload 在 Append 返回前归调用方持有；恢复回调期间仅在回调内借用。
type Record struct {
	TableID, Schema uint32
	LSN             uint64
	Payload         []byte
	// Large is a borrowed, CRC-checked payload for limited replay only.
	Large *io.SectionReader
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

// blocker 返回本段内仍有未检查点记录的最老表 ID（元数据按“表 × 段”缩放，与小批数量无关）。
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
// 只有所有相关表的水位都覆盖某个旧段后，才先同步后继段、再持久更新 HEAD，最后删除该旧段。
//
// 锁顺序：retire / barrier 在外，mu 在内；Close 先拿 retire、barrier 再拿 mu。
type Shared struct {
	replayLimits             map[uint32]int64
	mu                       sync.Mutex // 保护 LSN 分配、段摘要与状态字段
	retire                   sync.Mutex // 串行化 HEAD 持久化、段回收与 Close
	barrier                  sync.Mutex // 合并重叠的 Sync / SyncThrough 请求
	log                      *segmentLog
	segments                 []sharedSegment
	checkpoints, latest      map[uint32]uint64
	retained                 atomic.Int64
	headSlot                 int
	buf                      []byte
	err                      error
	closed                   bool
	dirEpoch, syncedDirEpoch uint64
	durableLSN               uint64 // 在 barrier 下确认“数据与目录项都已同步”的最高 LSN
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

func encodeSharedFrameHeader(frame []byte, lsn uint64, tableID, schema uint32) {
	n := uint32(len(frame) - 8)
	binary.LittleEndian.PutUint32(frame, n)
	frame[8] = sharedFrameType
	binary.LittleEndian.PutUint64(frame[9:], lsn)
	binary.LittleEndian.PutUint32(frame[17:], tableID)
	binary.LittleEndian.PutUint32(frame[21:], schema)
	binary.LittleEndian.PutUint32(frame[25:], ^n)
	binary.LittleEndian.PutUint32(frame[4:], disk.CRC32C(frame[8:]))
}

// AppendFramed 在调用方已预留前 SharedFrameHeaderSize(29B) 字节的帧缓冲上原地填充头与 CRC 并追加，
// 省去单表热路径的整块载荷拷贝与二次拼缓冲分配。返回分配的 LSN。
func (j *Shared) AppendFramed(tableID, schema uint32, frame []byte) (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.status(); err != nil {
		return 0, err
	}
	if tableID == 0 || schema == 0 || len(frame) < sharedFrameHeader || uint64(len(frame)-sharedFrameHeader) > math.MaxUint32-(sharedFrameHeader-8) {
		return 0, fmt.Errorf("invalid shared WAL record for table %d", tableID)
	}
	lsn := j.log.nextSeq
	if lsn == math.MaxUint64 {
		return 0, ErrWALSequence
	}
	encodeSharedFrameHeader(frame, lsn, tableID, schema)
	newSegment := j.log.f == nil || j.log.size >= j.log.maxSize
	if err := j.log.Append(frame, lsn); err != nil {
		j.err = err
		return 0, err
	}
	if newSegment {
		j.newSegment(lsn, HeaderSize)
	}
	s := &j.segments[len(j.segments)-1]
	s.track(tableID, lsn)
	j.latest[tableID] = lsn
	j.retained.Add(int64(len(frame)))
	s.size += int64(len(frame))
	return lsn, nil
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
		copy(frame[sharedFrameHeader:], r.Payload)
		encodeSharedFrameHeader(frame, first+uint64(i), r.TableID, r.Schema)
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
	// 单次超大客户端批次不长期钉住拼帧缓冲（上限 1 MiB）。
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

// SyncThrough 在 required==0 时同步当前日志尾；指定 required>0 时仅确保该 LSN 已同步
// （若其他表刚刚触发的同步已覆盖 required，可直接短路返回）。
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
		// 捕获 tail 之后可能已发生新段轮转；这里只声明已知目录代次已落盘的那个 tail。
		j.durableLSN = tail
	}
	return err
}

// Checkpoint 只能在对应表的 SERIES、数据区与 MANIFEST 都已落盘覆盖 through 后调用。
// 必须先持久化新的 HEAD 起点，才能物理删除前缀日志段。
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

	// 先同步新的头段并推进 HEAD，再回收旧前缀（前缀数据已由各表检查点持久化）。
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
