// Package valuecompress stores an already encoded payload as plain bytes or a
// standard Zstd frame. The payload's schema belongs to its caller.
package valuecompress

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// These are the two standard body tags in a QVP v1 value record.
const (
	packetPlain byte = iota
	packetZstd
)

const (
	maxRecordRows   = 1 << 16
	maxPayloadBytes = 64 << 20
)

// ErrRecord indicates invalid record metadata, length, checksum or compression.
var ErrRecord = errors.New("valuecompress: invalid record")

// Encoder's zero value compares an ordinary Zstd frame with the input bytes.
type Encoder struct {
	// CompressLiterals also tries Huffman coding when substring matches
	// are scarce. Both settings use the same packet decoder.
	CompressLiterals bool
}

// AppendRecord appends a QVP v1 record. rows is caller-supplied metadata.
// Use separate backing storage for dst and payload. On error dst is unchanged.
func (e Encoder) AppendRecord(dst, payload []byte, rows int) ([]byte, error) {
	if rows < 0 || rows > maxRecordRows || len(payload) == 0 || len(payload) > maxPayloadBytes {
		return dst, ErrRecord
	}
	dst = binary.AppendUvarint(dst, uint64(rows))
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	// Plain is the largest body we will store. Reserve its length field,
	// then compress directly into the caller's output, after the CRC and tag.
	sizeAt := len(dst)
	dst = binary.AppendUvarint(dst, uint64(1+len(payload)))
	crcAt := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, crc32.ChecksumIEEE(payload))
	dst = append(dst, packetZstd)
	bodyAt := len(dst)
	dst = AppendZstdFrame(dst, payload, e.CompressLiterals)
	frameSize := len(dst) - bodyAt
	if frameSize >= len(payload) {
		dst[bodyAt-1] = packetPlain
		return append(dst[:bodyAt], payload...), nil
	}
	// A smaller frame can also shorten the length field (e.g. 128 to 127).
	n := binary.PutUvarint(dst[sizeAt:], uint64(1+frameSize))
	return slices.Delete(dst, sizeAt+n, crcAt), nil
}

// Limit expansion both to the package ceiling and to the declared payload size.
var packetReader = sync.OnceValue(func() *zstd.Decoder {
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(maxPayloadBytes), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		panic(err)
	}
	return d
})

// DecodeRecord checks one complete record and returns its payload and row
// count. A plain payload shares the record's backing array. The caller's
// first-stage decoder checks that the payload contains the stated row count.
func DecodeRecord(data []byte) (payload []byte, rows int, err error) {
	var header [3]uint64
	for i := range header {
		value, n := binary.Uvarint(data)
		if n <= 0 {
			return nil, 0, ErrRecord
		}
		header[i], data = value, data[n:]
	}
	rowCount, rawSize, storedSize := header[0], header[1], header[2]
	if rowCount > maxRecordRows || rawSize == 0 || rawSize > maxPayloadBytes ||
		storedSize < 2 || storedSize > 1+maxPayloadBytes || len(data) < 5 || storedSize != uint64(len(data)-4) {
		return nil, 0, ErrRecord
	}
	check := binary.LittleEndian.Uint32(data)
	payload = data[5:len(data):len(data)]
	switch data[4] {
	case packetPlain:
	case packetZstd:
		var h zstd.Header
		if h.Decode(payload) != nil || h.Skippable || (h.HasFCS && h.FrameContentSize != rawSize) {
			return nil, 0, ErrRecord
		}
		payload, err = packetReader().DecodeAll(payload, make([]byte, 0, int(rawSize)))
		if err != nil {
			return nil, 0, ErrRecord
		}
	default:
		return nil, 0, ErrRecord
	}
	if uint64(len(payload)) != rawSize || crc32.ChecksumIEEE(payload) != check {
		return nil, 0, ErrRecord
	}
	return payload, int(rowCount), nil
}
