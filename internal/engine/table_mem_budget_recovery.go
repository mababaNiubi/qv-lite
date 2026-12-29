package engine

import (
	"bufio"
	"encoding/binary"
	"io"
	"strings"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/memtable"
	"github.com/mababaNiubi/qv-lite/internal/wal"
)

// 本文件实现开启表级写内存预算（WriteBufferBytes）后的“两阶段有界 WAL 回放”。
//
// 为什么不能像普通表那样扫一遍就边读边刷？
//   - 若日志尾部存在损坏或半截记录，提前刷出前缀并回收旧段会破坏原子恢复语义；
//   - 若一次性把全部未落盘日志读进内存，又会突破 WriteBufferBytes 预算上限。
//
// 两阶段流程：
//  1. 首次扫描（database.go 的 wal.OpenShared）：调 decodeRecord(..., validateOnly=true)，
//     只校验 CRC、序列连续性与单条记录总行数不超 maxBatchRows，期间绝不提交任何前缀。
//  2. 二次扫描（本文件 replayBounded）：先 Sync 确认完整历史落盘，再临时记入解码工作区开销；
//     逐条按整条记录预留额度（不够则同步刷出当前活动内存表腾空间，传 retireWAL=false 避免删掉正在读的段）；
//     全部段读完后退回临时开销，再统一向共享 WAL 上报检查点水位。

// replayBounded 执行二次有界回放。仅在 database.go 首轮扫描检测到存在启用 WriteBufferBytes 的表时调用。
func (d *Database) replayBounded(log *wal.Shared) error {
	if err := log.Sync(); err != nil {
		return err
	}
	// 解码阶段暂存的最大整条记录副本与读缓冲也计入表级预算峰值。
	for _, t := range d.open {
		if b := t.write.budget; b != nil {
			b.add(b.replayLimit() + walReaderWorkspace)
		}
	}
	if err := log.Replay(func(r wal.Record) error {
		t := d.open[r.TableID]
		if t.write.budget == nil {
			return nil
		}
		return t.decodeBudgetRecord(r, false)
	}); err != nil {
		return err
	}
	for id, t := range d.open {
		if b := t.write.budget; b != nil {
			t.returnWriteBuffer(b.replayLimit() + walReaderWorkspace)
			if through := t.man.currentWatermark(); through > 0 {
				if err := log.Checkpoint(id, through); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// replayRows 统计一条共享 WAL 记录内所有列子帧的总行数，并校验不超 maxBatchRows。
// 整条共享 WAL 记录只有一个 LSN，必须整条预留和提交，不能按子帧拆开提交。
func (tbl *Table) replayRows(frames []byte) (int, error) {
	total := 0
	for len(frames) > 0 {
		if len(frames) < 4 {
			return 0, errCorrupt
		}
		size := binary.LittleEndian.Uint32(frames)
		frames = frames[4:]
		if uint64(size) > uint64(len(frames)) {
			return 0, errCorrupt
		}
		f := frames[:size]
		frames = frames[size:]
		// Int/Bool 子帧开头多 2 字节（kind + flags），浮点子帧直接从 base varint 开始。
		if tbl.kind != columncodec.Float64 {
			if len(f) < 2 {
				return 0, errCorrupt
			}
			f = f[2:]
		}
		_, n := binary.Varint(f)
		if n <= 0 {
			return 0, errCorrupt
		}
		count, k := binary.Uvarint(f[n:])
		if k <= 0 || count == 0 {
			return 0, errCorrupt
		}
		if count > uint64(tbl.write.budget.maxBatchRows-total) {
			return 0, ErrWALFrameTooLarge
		}
		total += int(count)
	}
	return total, nil
}

// reserveReplay 为即将回放进活动内存表的整条记录预留空间；不够则先同步刷出当前活动内存表。
func (tbl *Table) reserveReplay(rows int) error {
	b := tbl.write.budget
	need := int64(rows)*memtable.ReservationPerRow + b.slotSlack
	m := tbl.write.active
	// 二次扫描已完成全日志校验。只在整条记录的边界刷出上一代。
	if need > b.stats.Limit-b.stats.Used || m.sealCharge(m.CapacityBytes()) >= tbl.opts.MemtableBytes {
		if err := tbl.flushReplayMemtable(); err != nil {
			return err
		}
	}
	if need > b.stats.Limit-b.stats.Used {
		return ErrWALFrameTooLarge
	}
	return nil
}

// flushReplayMemtable 在回放期间同步刷出当前内存表以释放预算。
// 传入 retireWAL=false：日志仍在二次扫描中，绝不能中途删除正在读取的旧段。
func (tbl *Table) flushReplayMemtable() error {
	m := tbl.write.active
	m.Retain()
	tbl.recordSeal(m, sealReplay)
	defer tbl.releaseWriteMemtable(m)
	tbl.write.active = tbl.newActiveMemtable()
	tbl.swap(func(s *snapshot) { s.active = tbl.write.active })
	_, err := tbl.commitMemtable(m, false)
	return err
}

func (b *writeBufferBudget) replayLimit() int64 {
	return int64(b.maxBatchRows) * bufferTransientBytes
}

// A batch using newly prepared series can carry a catalog prefix much larger than the actual point
// frames. Restore that prefix into catalog-owned strings during validation.
// The second pass sees the same CRC-checked, immutable log and restored IDs.
func (tbl *Table) decodeBudgetRecord(r wal.Record, validate bool) error {
	if r.Large == nil {
		return tbl.decodeRecord(r.LSN, r.Payload, nil, validate)
	}
	src := r.Large
	var tail [4]byte
	if _, err := src.ReadAt(tail[:], src.Size()-4); err != nil {
		return err
	}
	n := int64(binary.LittleEndian.Uint32(tail[:]))
	split := src.Size() - 4 - n
	if split <= 0 {
		return errCorrupt
	}
	if split+4 > tbl.write.budget.replayLimit() {
		return ErrWALFrameTooLarge
	}
	if validate {
		if tbl.replay.byID == nil {
			tbl.replay.byID = tbl.series.byID()
		}
		names := bufio.NewReader(io.NewSectionReader(src, split, n))
		var hdr [8]byte
		for n > 0 {
			if n < 8 {
				return errCorrupt
			}
			if _, err := io.ReadFull(names, hdr[:]); err != nil {
				return err
			}
			id := binary.LittleEndian.Uint32(hdr[:])
			size := int64(binary.LittleEndian.Uint32(hdr[4:]))
			n -= 8
			if size > n {
				return errCorrupt
			}
			var name strings.Builder
			name.Grow(int(size))
			for left := size; left > 0; {
				k := int(min(left, int64(names.Size())))
				data, err := names.Peek(k)
				if err != nil {
					return err
				}
				name.Write(data)
				_, _ = names.Discard(k)
				left -= int64(k)
			}
			if err := tbl.restoreName(id, name.String()); err != nil {
				return err
			}
			n -= size
		}
	}
	// Reuse normal row validation, reservation and atomic LSN publication.
	// The empty declarations trailer is zero initialized.
	frames := make([]byte, int(split+4))
	if _, err := src.ReadAt(frames[:split], 0); err != nil {
		return err
	}
	return tbl.decodeRecord(r.LSN, frames, nil, validate)
}
