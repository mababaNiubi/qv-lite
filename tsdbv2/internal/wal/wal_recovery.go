package wal

import (
	"errors"
	"strconv"
	"strings"
)

// ErrWALSequence reports a gap or repetition in the uncommitted frame history.
var ErrWALSequence = errors.New("tsdbv2: discontinuous WAL history")

// ErrUnsupportedWALFormat reports a checksummed WAL version or live frame type
// the reader does not understand.
var ErrUnsupportedWALFormat = errors.New("tsdbv2: unsupported WAL format")

func IsSegmentName(name string) bool {
	if len(name) != 24 || !strings.HasSuffix(name, ".wal") {
		return false
	}
	seq, err := strconv.ParseUint(name[:20], 10, 64)
	return err == nil && name == SegmentName(seq)
}
