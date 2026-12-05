package tsdbv2

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	walMagic       = "QVW2"
	walVersion     = 1
	walHeaderSize  = 20 // magic, version, flags, reserved, first sequence, crc
	walFrameHeader = 17 // length, crc32c, type, sequence
	walFrameData   = 1  // runs of a series' rows, each with a time block and a value block
	defaultWALSize = 64 << 20
	// coveredRotateSize is the size from which a fully committed open
	// segment is rotated, so the next commit can delete it.
	coveredRotateSize = 4 << 20
)

func walName(seq uint64) string { return fmt.Sprintf("%020d.wal", seq) }

type walSegment struct {
	name   string
	maxSeq uint64 // highest frame sequence in the segment, 0 when empty
}

// wal is an append-only sequence of numbered, checksummed frames. It only
// covers memtables that are not committed yet: a commit deletes every
// segment whose frames are all at or below its watermark.
type wal struct {
	mu            sync.Mutex // the flush goroutine retires segments while writers append
	dir           string
	maxSize       int64
	f             *os.File
	size          int64
	nextSeq       uint64       // first unwritten frame, also the start of the next worker hand-off
	syncedThrough uint64       // highest frame covered by a successful WAL sync
	segments      []walSegment // oldest first; the last one is open for append
	undone        []walSegment // retired segments whose file could not be removed yet
	dirty         atomic.Bool
}

// openWAL lists the segments, replays every frame above the manifest
// watermark through replay, and reopens the last segment for append. Replay
// stops at the first damaged or half frame and cuts the file there.
func openWAL(dir string, maxSize int64, watermark uint64, replay func(sid uint32, ts int64, val float64)) (*wal, error) {
	w := &wal{dir: dir, maxSize: maxSize, nextSeq: watermark + 1}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".wal") {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	var scratch scratchRows
	for _, name := range names {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		good, maxSeq, damaged := replaySegment(data, watermark, replay, &scratch)
		if maxSeq >= w.nextSeq {
			w.nextSeq = maxSeq + 1
		}
		if good < int64(len(data)) {
			if err := os.Truncate(path, good); err != nil {
				return nil, err
			}
		}
		// Older rotations could leave a header-only file with a stale
		// start. It holds no frames and must not become the next writer
		// or collide with a later segment of that name.
		staleEmpty := good == walHeaderSize && (name != walName(w.nextSeq) || binary.LittleEndian.Uint64(data[8:]) != w.nextSeq)
		if good == 0 || staleEmpty {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
		} else {
			w.segments = append(w.segments, walSegment{name: name, maxSeq: maxSeq})
		}
		if damaged {
			// Frames are written by one writer in sequence, so nothing
			// after a damaged frame can be trusted.
			for _, later := range names[slices.Index(names, name)+1:] {
				if err := os.Remove(filepath.Join(dir, later)); err != nil && !os.IsNotExist(err) {
					return nil, err
				}
			}
			break
		}
	}
	if n := len(w.segments); n > 0 {
		f, err := os.OpenFile(filepath.Join(dir, w.segments[n-1].name), os.O_WRONLY, 0)
		if err != nil {
			return nil, err
		}
		size, err := f.Seek(0, io.SeekEnd)
		if err != nil {
			f.Close()
			return nil, err
		}
		w.f, w.size = f, size
		w.dirty.Store(w.nextSeq-1 > watermark)
	} else if err := w.create(w.nextSeq); err != nil {
		return nil, err
	}
	return w, nil
}

func replaySegment(data []byte, watermark uint64, replay func(sid uint32, ts int64, val float64), scratch *scratchRows) (good int64, maxSeq uint64, damaged bool) {
	if len(data) == 0 {
		return 0, 0, true
	}
	if len(data) < walHeaderSize || string(data[:4]) != walMagic || data[4] != walVersion ||
		crc32c(data[:16]) != binary.LittleEndian.Uint32(data[16:]) {
		return 0, 0, true
	}
	off := walHeaderSize
	for off+walFrameHeader <= len(data) {
		n := int(binary.LittleEndian.Uint32(data[off:]))
		end := off + 8 + n
		if n < 9 || end > len(data) {
			break
		}
		body := data[off+8 : end]
		if crc32c(body) != binary.LittleEndian.Uint32(data[off+4:]) {
			break
		}
		seq := binary.LittleEndian.Uint64(body[1:])
		if seq > watermark {
			var err error
			switch body[0] {
			case walFrameData:
				err = decodeFramePayload(body[9:], replay, scratch)
			case walFrameColumns:
				err = decodeFrameColumns(body[9:], replay, scratch)
			default:
				err = errCorrupt
			}
			if err != nil {
				break
			}
		}
		maxSeq = seq
		off = end
	}
	return int64(off), maxSeq, off < len(data)
}

type scratchRows struct {
	sid []uint32
	ts  []int64
	val []float64
}

// decodeFramePayload walks the runs of one frame: base timestamp, run count,
// then per run a series delta, a row count, a time block and a value block.
func decodeFramePayload(b []byte, replay func(sid uint32, ts int64, val float64), s *scratchRows) error {
	base, n := binary.Varint(b)
	if n <= 0 {
		return errCorrupt
	}
	b = b[n:]
	runs, n := binary.Uvarint(b)
	if n <= 0 || runs > uint64(len(b)) {
		return errCorrupt
	}
	b = b[n:]
	var sid uint32
	var err error
	for i := uint64(0); i < runs; i++ {
		d, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		b = b[n:]
		sid = uint32(int64(sid) + d)
		rows, n := binary.Uvarint(b)
		if n <= 0 {
			return errCorrupt
		}
		b = b[n:]
		s.ts, b, err = decodeTimeBlock(b, base, s.ts[:0])
		if err != nil || len(s.ts) != int(rows) {
			return errCorrupt
		}
		s.val, b, err = decodeFloatBlock(b, int(rows), s.val[:0])
		if err != nil {
			return err
		}
		for k := range s.ts {
			replay(sid, s.ts[k], s.val[k])
		}
	}
	return nil
}

// The worker hands over contiguous frames in one write. nextSeq names the
// segment if it rotates here; lastSeq is the watermark for retiring it.
func (w *wal) append(frames []byte, lastSeq uint64) error {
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

func (w *wal) rotateLocked() error {
	previous := w.f
	if err := w.create(w.nextSeq); err != nil {
		return err
	}
	if previous != nil {
		return previous.Close()
	}
	return nil
}

func (w *wal) create(seq uint64) error {
	name := walName(seq)
	path := filepath.Join(w.dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	var hdr [walHeaderSize]byte
	copy(hdr[:4], walMagic)
	hdr[4] = walVersion
	binary.LittleEndian.PutUint64(hdr[8:], seq)
	binary.LittleEndian.PutUint32(hdr[16:], crc32c(hdr[:16]))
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
func (w *wal) truncateBefore(watermark uint64) error {
	w.mu.Lock()
	if n := len(w.segments); n > 0 {
		last := w.segments[n-1]
		if last.maxSeq != 0 && last.maxSeq <= watermark && w.size >= coveredRotateSize {
			if err := w.rotateLocked(); err != nil {
				w.mu.Unlock()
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

func (w *wal) sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	// Rotation closes the previous writer without forcing an fsync in
	// buffered mode. Sync must still cover its frames while they live in WAL.
	for _, seg := range w.segments[:len(w.segments)-1] {
		if seg.maxSeq <= w.syncedThrough {
			continue
		}
		f, err := os.OpenFile(filepath.Join(w.dir, seg.name), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		err = f.Sync()
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		w.syncedThrough = seg.maxSeq
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.syncedThrough = w.nextSeq - 1
	w.dirty.Store(false)
	return nil
}

func (w *wal) close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}
