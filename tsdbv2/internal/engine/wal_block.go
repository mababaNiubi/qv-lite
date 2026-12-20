package engine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// initialSchemaRevision 是建表时的初始模式版本号（标量表固定为 1）。
const initialSchemaRevision uint32 = 1

// 库级 WAL 单条记录的载荷布局（整张表的一个 ingest block，所有整数小端）：
//
//	[len u32 | 子帧 1][len u32 | 子帧 2]...   // 每个子帧保留时间/值列编码
//	[序列定义: sid u32 | tagLen u32 | tag]*   // 本块首次引用的序列名
//	[定义区长度 u32]                           // 放在末尾，恢复时先读尾部还原 tag→sid 再解子帧
//
// 之所以把序列定义放到块尾，是为了写端顺序构帧时不必回填帧头。

func (tbl *Table) prepareReplay() error {
	// 上一进程可能在写完 SERIES 后、同步前崩溃；先同步再回放，确保现有 ID 可依赖。
	if err := tbl.series.f.Sync(); err != nil {
		return err
	}
	tbl.replay.cutoff = tbl.man.expireBefore
	if tbl.opts.Retention > 0 {
		tbl.replay.cutoff = max(tbl.replay.cutoff, tbl.now()-int64(tbl.opts.Retention))
	}
	return nil
}

// finishStartup 在库级 WAL 扫描回放全部完成后调用，释放临时状态并启动表后台协程。
func (tbl *Table) finishStartup() error {
	cutoff := tbl.replay.cutoff
	tbl.replay = nil
	tbl.nextDeclared = tbl.series.nextID.Load()
	if tbl.opts.Retention > 0 {
		if _, err := tbl.Expire(cutoff); err != nil {
			return err
		}
	}
	tbl.startWorkers()
	return nil
}

// finishBlockFrame 把一个列式浮点子帧追加到 dst，并在开头写入子帧字节长度。
func (f *frameBuilder) finishBlockFrame(dst []byte, scale int) []byte {
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = f.appendColumns(dst, scale)
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start-4))
	return dst
}

func appendSeriesDecl(buf []byte, s *memtable.Series) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, s.ID)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(s.Tag)))
	return append(buf, s.Tag...)
}

// appendWALBlock 在块尾附上首次引用的序列定义和模式版本，写入所属库的共享 WAL 并记录分配的 LSN。
// 库写线程返回前，表写线程仍拥有构帧缓冲，不能复用它。
func (tbl *Table) appendWALBlock(touched []*seriesBuf) error {
	buf := tbl.write.walBuf
	start := len(buf)
	var byID map[uint32]*series
	for _, b := range touched {
		s := b.Identity()
		if s.ID < tbl.nextDeclared {
			continue
		}
		// PrepareTag(s) 可能提前分配了 ID；回放按 ID 连续重建目录，因此需补齐中间未写过的名称。
		if s.ID > tbl.nextDeclared {
			if byID == nil {
				byID = tbl.series.byID()
			}
			for tbl.nextDeclared < s.ID {
				missing := byID[tbl.nextDeclared]
				if missing == nil {
					err := fmt.Errorf("table %d: missing series %d before %d", tbl.id, tbl.nextDeclared, s.ID)
					tbl.fail(err)
					return err
				}
				buf = appendSeriesDecl(buf, &missing.Series)
				tbl.nextDeclared++
			}
		}
		buf = appendSeriesDecl(buf, s)
		tbl.nextDeclared++
	}
	if uint64(len(buf))+4 > math.MaxUint32 {
		err := errors.New("tsdbv2: shared WAL block exceeds maximum record length")
		tbl.fail(err)
		return err
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(buf)-start))
	revision := tbl.schema.Load().Revision
	records := [1]wal.Record{{TableID: tbl.id, Schema: revision, Payload: buf}}
	var startNs int64
	if tbl.ingest.timing {
		startNs = monotonicNanos()
	}
	err := tbl.owner.journal.append(records[:])
	if tbl.ingest.timing {
		in := &tbl.ingest
		in.mu.Lock()
		in.writeNs = append(in.writeNs, monotonicNanos()-startNs)
		in.writeN++
		in.writeBytes += int64(len(buf))
		in.mu.Unlock()
	}
	if err != nil {
		tbl.fail(err)
		return err
	}
	tbl.write.active.maxSeq = records[0].LSN
	tbl.write.walBuf = buf
	if qvp.VariablePayload(tbl.kind) && int64(cap(buf)) > tbl.opts.MemtableBytes {
		// 单个完整批可能超出封表目标；行已由内存表持有，此处可释放大构帧缓冲。
		tbl.write.walBuf = nil
		tbl.write.frame = frameBuilder{}
	}
	return nil
}

func (tbl *Table) applyWALRecord(lsn uint64, payload []byte) error {
	return tbl.decodeRecord(lsn, payload, tbl.schema.Load(), false)
}

// decodeRecord 解析一条共享 WAL 记录。
// validateOnly=true 用于有界内存表的首轮扫描：只还原序列目录并校验行，避免尾部仍可能损坏时提前提交前缀。
func (tbl *Table) decodeRecord(lsn uint64, payload []byte, schema *tableSchema, validateOnly bool) error {
	rp := tbl.replay
	if lsn <= tbl.man.watermark || lsn <= tbl.write.active.maxSeq || len(payload) < 4 {
		return errCorrupt
	}
	end := len(payload) - 4
	declLen := binary.LittleEndian.Uint32(payload[end:])
	if uint64(declLen) >= uint64(end) {
		return errCorrupt
	}
	split := end - int(declLen)
	if rp.byID == nil {
		rp.byID = tbl.series.byID()
	}
	if err := tbl.restoreSeriesNames(payload[split:end]); err != nil {
		return err
	}
	if tbl.write.budget != nil {
		rows, err := tbl.replayRows(payload[:split])
		if err != nil {
			return err
		}
		if !validateOnly {
			if err := tbl.reserveReplay(rows); err != nil {
				return err
			}
		}
	}
	var missing bool
	restore := func(id uint32, ts int64, word uint64) {
		s := rp.byID[id]
		if s == nil || ts < 0 {
			missing = true
		} else if !validateOnly && ts >= rp.cutoff {
			tbl.write.active.appendWord(s, ts, word)
		}
	}
	for frames := payload[:split]; len(frames) > 0; {
		if len(frames) < 4 {
			return errCorrupt
		}
		size := binary.LittleEndian.Uint32(frames)
		frames = frames[4:]
		if size == 0 || uint64(size) > uint64(len(frames)) {
			return errCorrupt
		}
		var err error
		switch tbl.kind {
		case columncodec.Float64:
			err = decodeFrameColumns(frames[:size], func(id uint32, ts int64, v float64) { restore(id, ts, math.Float64bits(v)) }, &rp.scratch)
		case columncodec.String, qvp.Dynamic, qvp.Structure:
			err = tbl.replayPayloadFrame(frames[:size], schema)
		default:
			err = decodeScalarFrame(frames[:size], tbl.kind, restore, &rp.scratch)
		}
		if err != nil {
			return err
		}
		if missing {
			return fmt.Errorf("invalid series or timestamp in table %d at LSN %d: %w", tbl.id, lsn, errCorrupt)
		}
		frames = frames[size:]
	}
	if validateOnly {
		return nil
	}
	if b := tbl.write.budget; b != nil {
		b.add(tbl.write.active.Settle())
	}
	// 即使整块数据都已过期，也要推进 maxSeq，使下次检查点覆盖这条 LSN。
	tbl.write.active.maxSeq = lsn
	return nil
}

func (tbl *Table) restoreSeriesNames(defs []byte) error {
	for len(defs) > 0 {
		if len(defs) < 8 {
			return errCorrupt
		}
		id := binary.LittleEndian.Uint32(defs)
		n := binary.LittleEndian.Uint32(defs[4:])
		defs = defs[8:]
		if uint64(n) > uint64(len(defs)) {
			return errCorrupt
		}
		name := string(defs[:n])
		defs = defs[n:]
		if old := tbl.replay.byID[id]; old != nil {
			if old.Tag != name {
				return errCorrupt
			}
			continue
		}
		if tbl.series.nextID.Load() != id || tbl.series.resolve(name) != nil {
			return errCorrupt
		}
		tbl.replay.byID[id] = tbl.series.create(name)
	}
	return nil
}
