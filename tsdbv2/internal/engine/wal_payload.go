package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"

type scratchRows struct {
	sid []uint32
	TS  []int64
	val []float64
}

var (
	ErrWALSequence          = wal.ErrWALSequence
	ErrUnsupportedWALFormat = wal.ErrUnsupportedWALFormat
)
