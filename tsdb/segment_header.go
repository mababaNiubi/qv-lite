package tsdb

import (
	"encoding/binary"
)

// segmentHeaderSize is the encoded size of one block header.
var segmentHeaderSize = int64(binary.Size(SegmentHeader{}))

// segmentHeaderRawSize is the fixed number of bytes a header occupies on disk.
const segmentHeaderRawSize = 32

// encodeSegmentHeader serializes h into its 32-byte big-endian form.
func encodeSegmentHeader(h *SegmentHeader) [segmentHeaderRawSize]byte {
	var buf [segmentHeaderRawSize]byte
	binary.BigEndian.PutUint32(buf[0:4], uint32(h.Attribute))
	binary.BigEndian.PutUint64(buf[4:12], uint64(h.MinTime))
	binary.BigEndian.PutUint64(buf[12:20], uint64(h.MaxTime))
	binary.BigEndian.PutUint64(buf[20:28], uint64(h.DataSize))
	binary.BigEndian.PutUint32(buf[28:32], h.Crc)
	return buf
}

// decodeSegmentHeader parses a raw 32-byte header.
func decodeSegmentHeader(data []byte, h *SegmentHeader) {
	h.Attribute = tagCode(binary.BigEndian.Uint32(data[0:4]))
	h.MinTime = int64(binary.BigEndian.Uint64(data[4:12]))
	h.MaxTime = int64(binary.BigEndian.Uint64(data[12:20]))
	h.DataSize = int64(binary.BigEndian.Uint64(data[20:28]))
	h.Crc = binary.BigEndian.Uint32(data[28:32])
}

// SegmentHeader is the fixed-size header of one block: its time range, tag
// code, payload size and CRC.
type SegmentHeader struct {
	Attribute tagCode `json:"attribute"`
	MinTime   int64   `json:"min_time"`
	MaxTime   int64   `json:"max_time"`
	DataSize  int64   `json:"data_size"`
	Crc       uint32  `json:"crc"`
}
