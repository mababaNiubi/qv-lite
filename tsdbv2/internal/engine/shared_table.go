package engine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// Revision of the managed table definition. The catalog stores the value kind.
const sharedScalarSchema uint32 = 1

// ErrManagedTable prevents a detached table from being opened with an empty
// private WAL while some of its rows are still in its parent database's log.
var ErrManagedTable = errors.New("tsdbv2: table belongs to a shared-WAL database")

type sharedTable struct {
	schema       atomic.Pointer[tableSchema]
	schemaGate   sync.RWMutex // admits structure batches under one immutable revision
	owner        *Database
	id           uint32
	kind         columncodec.Kind
	nextDeclared uint32             // IDs allocated in admission order, declared on first publication
	byID         map[uint32]*series // temporary recovery state
	scratch      scratchRows
	cutoff       int64
}

func openSharedTable(dir string, opts Options, id uint32, kind columncodec.Kind, owner *Database, definition ...*tableSchema) (*DB, error) {
	if owner == nil || id == 0 {
		return nil, fmt.Errorf("invalid shared table ID %d or missing database", id)
	}
	if kind != columncodec.Float64 && kind != columncodec.Int64 && kind != columncodec.Bool && !qvp.VariablePayload(kind) {
		return nil, fmt.Errorf("unsupported shared table storage kind %d", kind)
	}
	state := &sharedTable{id: id, owner: owner, kind: kind}
	if len(definition) > 0 {
		state.schema.Store(definition[0])
	}
	return openTableEngine(dir, opts, nil, state)
}

// The leading zero length is reserved in the standalone SERIES format.
// Managed tables carry their stable ID in this file even when copied alone.
const sharedSeriesMagic = "\x00\x00\x00\x00QVS1"
const sharedSeriesHeader = 16

func seriesHeaderOffset(data []byte, id uint32) (int, error) {
	if len(data) >= 7 && string(data[:7]) == sharedSeriesMagic[:7] {
		if id == 0 {
			return 0, ErrManagedTable
		}
		if len(data) < sharedSeriesHeader || data[7] != sharedSeriesMagic[7] || binary.LittleEndian.Uint32(data[8:]) != id ||
			binary.LittleEndian.Uint32(data[12:]) != crc32c(data[:12]) {
			return 0, fmt.Errorf("managed SERIES header for table %d: %w", id, errCorrupt)
		}
		return sharedSeriesHeader, nil
	}
	if id != 0 && len(data) != 0 {
		return 0, fmt.Errorf("missing managed SERIES header for table %d: %w", id, errCorrupt)
	}
	return 0, nil
}

func (db *DB) prepareSharedReplay() error {
	info, err := db.cat.f.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		if db.man.records != 0 {
			return fmt.Errorf("managed table %d has an empty SERIES file: %w", db.shared.id, errCorrupt)
		}
		header := append([]byte(nil), sharedSeriesMagic...)
		header = binary.LittleEndian.AppendUint32(header, db.shared.id)
		header = binary.LittleEndian.AppendUint32(header, crc32c(header))
		if _, err := db.cat.f.Write(header); err != nil {
			return err
		}
		db.cat.fileBytes = sharedSeriesHeader
	}
	// A previous process might have written SERIES during a checkpoint and
	// died before syncing it. New records can refer to these existing IDs.
	if err := db.cat.f.Sync(); err != nil {
		return err
	}
	db.shared.cutoff = db.man.expireBefore
	if db.opts.Retention > 0 {
		db.shared.cutoff = max(db.shared.cutoff, db.now()-int64(db.opts.Retention))
	}
	return nil
}

// The database dispatches its recovery scan before starting table workers.
func (db *DB) startShared() error {
	state := db.shared
	state.byID = nil
	state.scratch = scratchRows{}
	state.nextDeclared = db.cat.nextID.Load()
	if db.opts.Retention > 0 {
		if _, err := db.Expire(state.cutoff); err != nil {
			return err
		}
	}
	db.startWorkers()
	return nil
}

// One checksummed shared record contains one ingest block. Column frames
// retain their time and value encoding. Each has a four-byte length. New
// series definitions follow the frames, with a final four-byte section size
// so recovery can restore the names before decoding the first point.
func (f *frameBuilder) finishShared(dst []byte, scale int) []byte {
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = f.appendColumns(dst, scale)
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start-4))
	return dst
}

func appendSharedName(buf []byte, s *memtable.Series) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, s.ID)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(s.Tag)))
	return append(buf, s.Tag...)
}

// appendSharedWAL 随块写出首次引用的序列定义和模式版本，保留库分配的 LSN。
// 库写线程返回前，表写线程仍拥有构帧缓冲，不能复用它。
func (db *DB) appendSharedWAL(touched []*seriesBuf) error {
	state := db.shared
	buf := db.write.walBuf
	start := len(buf)
	var byID map[uint32]*series
	for _, b := range touched {
		s := b.Identity()
		if s.ID < state.nextDeclared {
			continue
		}
		// 预解析可能预先分配 ID。回放按 ID 顺序重建目录，因此需要补齐中间的名称。
		if s.ID > state.nextDeclared {
			if byID == nil {
				byID = db.cat.byID()
			}
			for state.nextDeclared < s.ID {
				missing := byID[state.nextDeclared]
				if missing == nil {
					err := fmt.Errorf("table %d: missing series %d before %d", state.id, state.nextDeclared, s.ID)
					db.fail(err)
					return err
				}
				buf = appendSharedName(buf, &missing.Series)
				state.nextDeclared++
			}
		}
		buf = appendSharedName(buf, s)
		state.nextDeclared++
	}
	if uint64(len(buf))+4 > math.MaxUint32 {
		err := errors.New("tsdbv2: shared WAL block exceeds maximum record length")
		db.fail(err)
		return err
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(buf)-start))
	revision := sharedScalarSchema
	if def := state.schema.Load(); def != nil {
		revision = def.Revision
	}
	records := [1]wal.Record{{TableID: state.id, Schema: revision, Payload: buf}}
	if err := state.owner.journal.append(records[:]); err != nil {
		db.fail(err)
		return err
	}
	db.write.active.maxSeq = records[0].LSN
	db.write.walBuf = buf
	if qvp.VariablePayload(state.kind) && int64(cap(buf)) > db.opts.MemtableBytes {
		// 单个完整批可能超出封表目标。行由内存表持有，构帧工作区可在此释放。
		db.write.walBuf = nil
		db.write.frame = frameBuilder{}
	}
	return nil
}

func (db *DB) applySharedRecord(lsn uint64, payload []byte) error {
	return db.applySharedRecordWithSchema(lsn, payload, db.shared.schema.Load())
}

func (db *DB) applySharedRecordWithSchema(lsn uint64, payload []byte, schema *tableSchema) error {
	state := db.shared
	if lsn <= db.man.watermark || lsn <= db.write.active.maxSeq || len(payload) < 4 {
		return errCorrupt
	}
	end := len(payload) - 4
	n := binary.LittleEndian.Uint32(payload[end:])
	if uint64(n) >= uint64(end) {
		return errCorrupt
	}
	split := end - int(n)
	if state.byID == nil {
		state.byID = db.cat.byID()
	}
	if err := db.restoreSharedNames(payload[split:end]); err != nil {
		return err
	}
	var missing bool
	restore := func(id uint32, ts int64, word uint64) {
		s := state.byID[id]
		if s == nil || ts < 0 {
			missing = true
		} else if ts >= state.cutoff {
			db.write.active.appendWord(s, ts, word)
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
		switch state.kind {
		case columncodec.Float64:
			err = decodeFrameColumns(frames[:size], func(id uint32, ts int64, v float64) { restore(id, ts, math.Float64bits(v)) }, &state.scratch)
		case columncodec.String, qvp.Dynamic, qvp.Structure:
			err = db.replayPayloadFrame(frames[:size], schema)
		default:
			err = decodeScalarFrame(frames[:size], state.kind, restore, &state.scratch)
		}
		if err != nil {
			return err
		}
		if missing {
			return fmt.Errorf("invalid series or timestamp in table %d at LSN %d: %w", state.id, lsn, errCorrupt)
		}
		frames = frames[size:]
	}
	// Even an all-expired block has to cross the next checkpoint.
	db.write.active.maxSeq = lsn
	return nil
}

func (db *DB) restoreSharedNames(defs []byte) error {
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
		if old := db.shared.byID[id]; old != nil {
			if old.Tag != name {
				return errCorrupt
			}
			continue
		}
		if db.cat.nextID.Load() != id || db.cat.resolve(name) != nil {
			return errCorrupt
		}
		db.shared.byID[id] = db.cat.create(name)
	}
	return nil
}
