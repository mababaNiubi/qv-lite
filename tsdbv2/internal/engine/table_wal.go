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

// 本文件负责单张表与库级共享 WAL（dbJournal）之间的记录封装、回放解码与启动交接。
//
// 单条库级 WAL 记录的载荷布局（对应一整块 ingestBlock，所有整数小端）：
//
//	[len u32 | 子帧 1][len u32 | 子帧 2]...    // 各子帧保留列式时间/值编码
//	[序列定义: sid u32 | tagLen u32 | tag]*    // 本块首次引用的序列名称
//	[定义区长度 u32]                            // 放末尾：写端顺写不用回填头；回放先读尾部还原 tag→sid 再解子帧
//
// 关键不变量：
//   - 序列定义必须按 sid 连续递增声明。PrepareTag(s) 可能提前分配了未写入的 sid，因此 appendWALBlock
//     遇到跳号时必须把中间未声明的名称一并补齐，否则恢复时 restoreSeriesNames 会判定目录损坏。
//   - 即使某条记录里的行已全部过期，回放仍必须推进 active.maxSeq，使下次检查点覆盖这条 LSN。
//
// 阅读顺序：启动衔接（prepareReplay / finishStartup）→ 写入封装（finishBlockFrame / appendWALBlock）→ 恢复回放（applyWALRecord / decodeRecord / restoreSeriesNames）。

// initialSchemaRevision 是建表时的初始模式版本号（标量表固定为 1）。
const initialSchemaRevision uint32 = 1

func (tbl *Table) prepareReplay() error {
	// 上一进程可能在写完 SERIES 记录后、同步前崩溃；先 Sync 确保恢复所依赖的既有 ID 已落盘。
	if err := tbl.series.f.Sync(); err != nil {
		return err
	}
	tbl.replay.cutoff = tbl.man.expireBefore
	if tbl.opts.Retention > 0 {
		tbl.replay.cutoff = max(tbl.replay.cutoff, tbl.now()-int64(tbl.opts.Retention))
	}
	return nil
}

// finishStartup 在共享 WAL 扫描回放全部完成后调用：释放临时回放状态、初始化 nextDeclared 并启动后台协程。
func (tbl *Table) finishStartup() error {
	cutoff := tbl.replay.cutoff
	tbl.replay = nil
	tbl.nextDeclared = tbl.series.nextID.Load()
	if tbl.opts.Retention > 0 {
		if _, err := tbl.Expire(cutoff); err != nil {
			return err
		}
	}
	// 普通回放必须等共享 WAL 校验结束才能提交。若最后一代已经达到目标，
	// 在启动工作线程前将其移入封存队列，避免无后续写入时长期占用活动表。
	tbl.write.mu.Lock()
	m := tbl.write.active
	capacity := m.CapacityBytes()
	tbl.activeCapacity.Store(capacity)
	if m.sealCharge(capacity) >= tbl.opts.MemtableBytes {
		tbl.sealLocked(sealReplay)
	}
	tbl.write.mu.Unlock()
	tbl.startWorkers()
	return nil
}

// -----------------------------------------------------------------------------
// 写入封装：把子帧列表和首次引用的序列声明拼成一条共享 WAL 记录并交给 dbJournal
// -----------------------------------------------------------------------------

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

// appendWALBlock 在块尾附上首次引用的序列声明与定义区长度，原地交由所属库的 dbJournal.appendFramed
// 填充开头预留的 29B 共享 WAL 帧头并零拷贝追加，最后更新 active.maxSeq。
func (tbl *Table) appendWALBlock(touched []*seriesBuf) error {
	buf := tbl.write.walBuf
	start := len(buf)
	var byID map[uint32]*series
	for _, b := range touched {
		s := b.Identity()
		if s.ID < tbl.nextDeclared {
			continue
		}
		// 定长表每行临时预留中的 1/4 和半个固定工作区可用于声明。
		// 跳号可能覆盖任意多个预注册名，直接同步已有目录前缀，避免复制或建立全量映射。
		if budget := tbl.write.budget; budget != nil && (s.ID > tbl.nextDeclared ||
			int64(len(buf)-start)+int64(len(s.Tag))+8 > int64(len(touched))*(bufferTransientBytes/4)+budget.workspace/2) {
			next, _, err := tbl.series.persist()
			if err != nil {
				tbl.fail(err)
				return err
			}
			tbl.nextDeclared = next
			break // 本块引用的 ID 均已包含在刚同步的前缀内
		}
		// PrepareTag(s) 可能提前分配了更高 sid；为满足回放时 sid 严格连续递增，补声明中间所有未写过的 tag。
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
	if len(buf) < wal.SharedFrameHeaderSize || uint64(len(buf)-wal.SharedFrameHeaderSize)+4 > math.MaxUint32-(wal.SharedFrameHeaderSize-8) {
		err := errors.New("tsdbv2: shared WAL block exceeds maximum record length")
		tbl.fail(err)
		return err
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(buf)-start))
	revision := tbl.schema.Load().Revision
	var startNs int64
	if tbl.ingest.timing {
		startNs = monotonicNanos()
	}
	lsn, err := tbl.owner.journal.appendFramed(tbl.id, revision, buf)
	if tbl.ingest.timing {
		in := &tbl.ingest
		in.mu.Lock()
		in.writeNs = append(in.writeNs, monotonicNanos()-startNs)
		in.writeN++
		in.writeBytes += int64(len(buf) - wal.SharedFrameHeaderSize)
		in.mu.Unlock()
	}
	if err != nil {
		tbl.fail(err)
		return err
	}
	tbl.write.active.maxSeq = lsn
	tbl.write.walBuf = buf
	if qvp.VariablePayload(tbl.kind) && int64(cap(buf)) > tbl.ingestTextLimit() {
		// 单个超大变长批可能超过 MemtableBytes；行已由内存表持有，立刻释放大构帧缓冲避免长期占内存。
		tbl.write.walBuf = nil
		tbl.write.frame = frameBuilder{}
	}
	return nil
}

// -----------------------------------------------------------------------------
// 恢复回放：先读尾部还原序列声明，再按表类型逐子帧解码还原
// -----------------------------------------------------------------------------

func (tbl *Table) applyWALRecord(lsn uint64, payload []byte) error {
	return tbl.decodeRecord(lsn, payload, tbl.schema.Load(), false)
}

// decodeRecord 解析一条共享 WAL 记录。
// validateOnly=true 仅供启用 WriteBufferBytes 的首轮扫描（见 table_mem_budget_recovery.go）：
// 只验证尾部序列声明、行数不超 maxBatchRows 及每帧编码合法性，避免尾部仍可能损坏时提前提交前缀。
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
	// 即使本块全部数据都已过期，也要推进 maxSeq，使下次检查点覆盖这条 LSN。
	tbl.write.active.maxSeq = lsn
	return nil
}

// restoreSeriesNames 还原记录尾部的序列定义区。
// 若 ID 已存在则校验名称一致；若是新 ID 则强制要求严格等于 nextID 且名称未重复（防跳号/串名）。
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
		if err := tbl.restoreName(id, name); err != nil {
			return err
		}
	}
	return nil
}

func (tbl *Table) restoreName(id uint32, name string) error {
	if old := tbl.replay.byID[id]; old != nil {
		if old.Tag != name {
			return errCorrupt
		}
		return nil
	}
	if tbl.series.nextID.Load() != id || tbl.series.resolve(name) != nil {
		return errCorrupt
	}
	tbl.replay.byID[id] = tbl.series.create(name)
	return nil
}
