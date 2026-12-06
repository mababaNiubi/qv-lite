package tsdbv2

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ErrWALSequence reports a gap or repetition in the uncommitted frame history.
var ErrWALSequence = errors.New("tsdbv2: discontinuous WAL history")

// ErrUnsupportedWALFormat reports a checksummed WAL version or live frame type
// the reader does not understand.
var ErrUnsupportedWALFormat = errors.New("tsdbv2: unsupported WAL format")

func walSegmentName(name string) bool {
	if len(name) != 24 || !strings.HasSuffix(name, ".wal") {
		return false
	}
	seq, err := strconv.ParseUint(name[:20], 10, 64)
	return err == nil && name == walName(seq)
}

// openWAL validates the complete uncommitted history before changing files.
// Only the last segment can legitimately end in an interrupted append.
func openWAL(dir string, maxSize int64, watermark uint64, replay func(uint32, int64, float64)) (*wal, error) {
	entries, err := os.ReadDir(dir) // sorted by name, hence by segment number
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() && walSegmentName(e.Name()) {
			names = append(names, e.Name())
		}
	}
	w := &wal{dir: dir, maxSize: maxSize, nextSeq: watermark + 1}
	var scratch scratchRows
	type repair struct {
		path string
		keep int // zero removes an obsolete or incomplete empty segment
	}
	var repairs []repair
	for i, name := range names {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		good, maxSeq, err := w.replaySegment(data, watermark, replay, &scratch)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if (good == 0 || good < len(data)) && i != len(names)-1 {
			return nil, fmt.Errorf("%s at offset %d before %s: %w", name, good, names[i+1], errCorrupt)
		}
		if good == 0 {
			repairs = append(repairs, repair{path, 0})
			continue
		}
		if good == walHeaderSize {
			first := binary.LittleEndian.Uint64(data[8:])
			if first > w.nextSeq && name == walName(first) {
				return nil, fmt.Errorf("%s: %w: expected frame %d before segment %d", name, ErrWALSequence, w.nextSeq, first)
			}
			if first != w.nextSeq || name != walName(w.nextSeq) {
				// A covered rotation in older V2 could leave a stale empty segment.
				repairs = append(repairs, repair{path, 0})
				continue
			}
		}
		w.segments = append(w.segments, walSegment{name: name, maxSeq: maxSeq})
		if good < len(data) {
			repairs = append(repairs, repair{path, good})
		}
	}
	for _, r := range repairs {
		if r.keep == 0 {
			err = os.Remove(r.path)
		} else {
			err = os.Truncate(r.path, int64(r.keep))
		}
		if err != nil {
			return nil, err
		}
	}
	if len(w.segments) == 0 {
		if err := w.create(w.nextSeq); err != nil {
			return nil, err
		}
		return w, nil
	}
	last := w.segments[len(w.segments)-1]
	w.f, err = os.OpenFile(filepath.Join(dir, last.name), os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if w.size, err = w.f.Seek(0, io.SeekEnd); err != nil {
		w.f.Close()
		return nil, err
	}
	w.dirty.Store(w.nextSeq-1 > watermark)
	return w, nil
}

// replaySegment returns the byte length of the checksummed prefix. A verified
// record with a sequence, format or payload error cannot be treated as a torn tail.
func (w *wal) replaySegment(data []byte, watermark uint64, replay func(uint32, int64, float64), scratch *scratchRows) (int, uint64, error) {
	if len(data) < walHeaderSize || crc32c(data[:16]) != binary.LittleEndian.Uint32(data[16:]) {
		return 0, 0, nil
	}
	if string(data[:4]) != walMagic || data[4] != walVersion {
		return 0, 0, fmt.Errorf("%w: magic %q version %d", ErrUnsupportedWALFormat, data[:4], data[4])
	}
	var maxSeq uint64
	off := walHeaderSize
	for len(data)-off >= walFrameHeader {
		n := uint64(binary.LittleEndian.Uint32(data[off:]))
		if n < 9 || n > uint64(len(data)-off-8) {
			break
		}
		end := off + 8 + int(n)
		body := data[off+8 : end]
		if crc32c(body) != binary.LittleEndian.Uint32(data[off+4:]) {
			break
		}
		seq := binary.LittleEndian.Uint64(body[1:])
		if seq > watermark {
			if seq != w.nextSeq {
				return off, maxSeq, fmt.Errorf("%w: expected frame %d, found %d", ErrWALSequence, w.nextSeq, seq)
			}
			var err error
			switch body[0] {
			case walFrameData:
				err = decodeFramePayload(body[9:], replay, scratch)
			case walFrameColumns:
				err = decodeFrameColumns(body[9:], replay, scratch)
			default:
				err = fmt.Errorf("%w: frame type %d", ErrUnsupportedWALFormat, body[0])
			}
			if err != nil {
				return off, maxSeq, fmt.Errorf("frame %d: %w", seq, err)
			}
			w.nextSeq++
		}
		maxSeq = max(maxSeq, seq)
		off = end
	}
	return off, maxSeq, nil
}
