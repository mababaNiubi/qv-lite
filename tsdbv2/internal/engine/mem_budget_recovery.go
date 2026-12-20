package engine

import (
	"encoding/binary"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// 一条库级记录只有一个 LSN。先累计其中所有列帧的行数，不能按帧分别提交。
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

// 第一次扫描已验证完整历史。先同步日志，再允许回放期间刷出已验证的前缀。
// 所有段读完才登记新的回收水位，避免删除还在读取的段。
func (d *Database) replayBounded(log *wal.Shared) error {
	if err := log.Sync(); err != nil {
		return err
	}
	for _, t := range d.open {
		if b := t.write.budget; b != nil {
			b.add(int64(b.maxBatchRows)*bufferTransientBytes + walReaderWorkspace)
		}
	}
	if err := log.Replay(func(r wal.Record) error {
		t := d.open[r.TableID]
		if t.write.budget == nil {
			return nil
		}
		return t.applyWALRecord(r.LSN, r.Payload)
	}); err != nil {
		return err
	}
	for id, t := range d.open {
		if b := t.write.budget; b != nil {
			t.returnWriteBuffer(int64(b.maxBatchRows)*bufferTransientBytes + walReaderWorkspace)
			if through := t.man.currentWatermark(); through > 0 {
				if err := log.Checkpoint(id, through); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (tbl *Table) reserveReplay(rows int) error {
	b := tbl.write.budget
	need := int64(rows)*memtable.ReservationPerRow + b.slotSlack
	if need > b.stats.Limit-b.stats.Used {
		if err := tbl.flushReplayMemtable(); err != nil {
			return err
		}
	}
	if need > b.stats.Limit-b.stats.Used {
		return ErrWALFrameTooLarge
	}
	return nil
}

func (tbl *Table) flushReplayMemtable() error {
	m := tbl.write.active
	m.Retain()
	defer tbl.releaseWriteMemtable(m)
	tbl.write.active = tbl.newActiveMemtable()
	tbl.swap(func(s *snapshot) { s.active = tbl.write.active })
	return tbl.commitMemtable(m, false)
}
