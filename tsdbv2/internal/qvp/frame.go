package qvp

import (
	"encoding/binary"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// FrameHeader 记录压缩前后的长度、正文校验和以及实际使用的压缩方式。
func FrameHeader(raw, payload []byte, codec byte) [FrameHeaderSize]byte {
	var header [FrameHeaderSize]byte
	binary.LittleEndian.PutUint32(header[0:], uint32(len(raw)))
	binary.LittleEndian.PutUint32(header[4:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[8:], disk.CRC32C(raw))
	header[12] = codec
	return header
}

// DecodeFrame 校验帧大小和正文校验和，返回借用 scratch 的解压结果。
func DecodeFrame(frame, scratch []byte, decoder *zstd.Decoder) ([]byte, error) {
	if len(frame) < FrameHeaderSize {
		return nil, disk.ErrCorrupt
	}
	rawLen := binary.LittleEndian.Uint32(frame)
	payload := frame[FrameHeaderSize:]
	if rawLen > FrameLimit || uint64(binary.LittleEndian.Uint32(frame[4:])) != uint64(len(payload)) {
		return nil, disk.ErrCorrupt
	}
	var raw []byte
	switch frame[12] {
	case ZstdFrame:
		var err error
		raw, err = decoder.DecodeAll(payload, scratch[:0])
		if err != nil {
			return nil, err
		}
	case PlainFrame:
		raw = append(scratch[:0], payload...)
	default:
		return nil, disk.ErrCorrupt
	}
	if uint64(len(raw)) != uint64(rawLen) || disk.CRC32C(raw) != binary.LittleEndian.Uint32(frame[8:]) {
		return nil, disk.ErrCorrupt
	}
	return raw, nil
}
