package engine

import (
	"encoding/binary"
	"fmt"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

type scratchRows struct {
	sid []uint32
	TS  []int64
	val []float64
}

// decodeFramePayload walks the runs of one frame: base timestamp, run count,
// then per run a series delta, a row count, a time block and a value block.
func decodeFramePayload(b []byte, replay func(sid uint32, ts int64, val float64), s *scratchRows, limit int) error {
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
		if limit > 0 {
			if rows > uint64(limit) {
				return ErrWALFrameTooLarge
			}
			limit -= int(rows)
			if limit == 0 && i+1 < runs {
				return ErrWALFrameTooLarge
			}
		}
		s.TS, b, err = disk.DecodeTimeBlock(b, base, int(rows), s.TS[:0])
		if err != nil {
			return errCorrupt
		}
		s.val, b, err = decodeFloatBlock(b, int(rows), s.val[:0])
		if err != nil {
			return err
		}
		for k := range s.TS {
			replay(sid, s.TS[k], s.val[k])
		}
	}
	return nil
}

// openWAL validates the complete uncommitted history before changing files.
// Only the last segment can legitimately end in an interrupted append.
func openWAL(dir string, maxSize int64, watermark uint64, replay func(uint32, int64, float64)) (*wal.Log, error) {
	var scratch scratchRows
	if replay == nil {
		replay = ignoreWALRow
	}
	return wal.Open(dir, maxSize, watermark, 0, func(_ uint64, kind byte, data []byte) error {
		return decodeWALFrame(kind, data, replay, &scratch, 0)
	})
}

func ignoreWALRow(uint32, int64, float64) {}

func decodeWALFrame(kind byte, data []byte, replay func(uint32, int64, float64), scratch *scratchRows, limit int) error {
	switch kind {
	case walFrameColumns:
		if limit > 0 {
			_, n := binary.Varint(data)
			if n <= 0 {
				return errCorrupt
			}
			rows, n := binary.Uvarint(data[n:])
			if n <= 0 {
				return errCorrupt
			}
			if rows > uint64(limit) {
				return fmt.Errorf("%w: %d rows, maximum %d", ErrWALFrameTooLarge, rows, limit)
			}
		}
		return decodeFrameColumns(data, replay, scratch)
	case wal.LegacyFloatFrame:
		return decodeFramePayload(data, replay, scratch, limit)
	default:
		return fmt.Errorf("%w: frame type %d", ErrUnsupportedWALFormat, kind)
	}
}

var (
	ErrWALSequence          = wal.ErrWALSequence
	ErrUnsupportedWALFormat = wal.ErrUnsupportedWALFormat
)
