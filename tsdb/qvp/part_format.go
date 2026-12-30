// Package qvp 实现分区数据区的正文格式、帧、行组、索引和值列编码。
// archive 子包负责把完整数据区放进可追加的分区文件。
package qvp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/mababaNiubi/qv-lite/tsdb/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdb/disk"
	"github.com/mababaNiubi/qv-lite/tsdb/qvp/archive"
)

// QVP2 数据区正文布局（统一头尾，所有偏移均从正文开头算起，小端，CRC32C）：
//
//	文件头 80B：magic("QVP2") | version(11) | codec | kind | flags(bit0: flush, bit1: short groups) | partition(8B) | id(8B)
//	            | rows(8B) | sidLo(4B) | sidHi(4B) | minTs(8B) | maxTs(8B)
//	            | dirOff(8B) | dirLen(4B) | frames(4B) | dirRawLen(4B, 0=未压缩) | crc(4B)
//	数据帧序列：[rawLen u32 | compLen u32 | rawCRC u32 | codec u8 | payload]...
//	稀疏行组目录：按 (sid, ts) 排序，差分编码，1KiB..1MiB 内可选 Zstd 压缩
//	文件尾 32B：magic("QVP2") | dirOff(8B) | dirLen(4B) | dirCRC(4B) | schemaRevision(4B) | reserved(4B) | crc(4B)
const (
	FrameLimit      = 4 * FrameTarget
	MaxTextBytes    = FrameTarget
	Magic           = "QVP2"
	Version         = 11 // 所有表共用同一个区头，由 kind 选择值列解码器。
	flagFlush       = 1
	flagShortGroups = 2
	HeaderSize      = 80
	FrameHeaderSize = 13
	FooterSize      = 32
	PlainFrame      = 0
	ZstdFrame       = 1
	FlushGroupRows  = 512
	MergeGroupRows  = 4096
	GroupTarget     = 32 << 10 // 单个行组编码长度达到该阈值后封组
	FrameTarget     = 64 << 10 // 单个压缩帧的目标未压缩长度
)

// ErrUnsupportedPartVersion 表示遇到头校验合法但版本/类型不支持的区（保留原文件供兼容读取器使用）。
var ErrUnsupportedPartVersion = errors.New("tsdbv2: unsupported part version")

type Layout struct {
	Flush          bool
	ShortGroups    bool
	SchemaRevision uint32
	Kind           columncodec.Kind
	Rows           uint64
	Frames         uint32
	DirOff         int64
	DirLen         uint32
	DirCRC         uint32
	DirRawLen      uint32 // 0 表示目录原样未压缩
}

func (l Layout) Header(ref archive.Ref, codec byte, d *Directory) []byte {
	h := make([]byte, HeaderSize)
	copy(h, Magic)
	h[4], h[5], h[6] = Version, codec, byte(l.Kind)
	if l.Flush {
		h[7] = flagFlush
	}
	if l.ShortGroups {
		h[7] |= flagShortGroups // 包含短行组，与刷盘标志独立。
	}
	le := binary.LittleEndian
	le.PutUint64(h[8:], ref.Partition)
	le.PutUint64(h[16:], ref.ID)
	le.PutUint64(h[24:], l.Rows)
	if d.N > 0 {
		lo, hi := d.TimeRange()
		le.PutUint32(h[32:], d.SidLo[0])
		le.PutUint32(h[36:], d.SidHi[d.N-1])
		le.PutUint64(h[40:], uint64(lo))
		le.PutUint64(h[48:], uint64(hi))
	}
	le.PutUint64(h[56:], uint64(l.DirOff))
	le.PutUint32(h[64:], l.DirLen)
	le.PutUint32(h[68:], l.Frames)
	le.PutUint32(h[72:], l.DirRawLen)
	le.PutUint32(h[76:], disk.CRC32C(h[:76]))
	return h
}

func (l Layout) Footer() []byte {
	f := make([]byte, FooterSize)
	copy(f, Magic)
	le := binary.LittleEndian
	le.PutUint64(f[4:], uint64(l.DirOff))
	le.PutUint32(f[12:], l.DirLen)
	le.PutUint32(f[16:], l.DirCRC)
	le.PutUint32(f[20:], l.SchemaRevision)
	le.PutUint32(f[28:], disk.CRC32C(f[:28]))
	return f
}

// ReadLayout 先验证头尾校验和，再检查版本和目录位置。
// 调用方传入的数据范围从 QVP 正文起算，不包含外层归档封套。
func ReadLayout(f io.ReaderAt, size int64, path string, ref archive.Ref) (Layout, error) {
	var h [HeaderSize]byte
	if _, err := f.ReadAt(h[:], 0); err != nil {
		return Layout{}, err
	}
	le := binary.LittleEndian
	if string(h[:4]) != Magic || le.Uint32(h[76:]) != disk.CRC32C(h[:76]) {
		return Layout{}, disk.ErrCorrupt
	}
	// magic、version 与头校验构成公共 QVP2 封套；确认头部完整后才信任版本号。
	// v11 adds a frameTicks layout. All v10 bodies use the same read path.
	if h[4] != Version && h[4] != 10 {
		return Layout{}, fmt.Errorf("%w %d in %s", ErrUnsupportedPartVersion, h[4], path)
	}
	kind := columncodec.Kind(h[6])
	if h[7]&^(flagFlush|flagShortGroups) != 0 || h[7]&flagShortGroups != 0 && VariablePayload(kind) {
		return Layout{}, disk.ErrCorrupt
	}
	switch kind {
	case columncodec.Float64, columncodec.Int64, columncodec.Bool, columncodec.String, Dynamic, Structure:
	default:
		return Layout{}, fmt.Errorf("%w kind %d in %s", ErrUnsupportedPartVersion, kind, path)
	}
	if le.Uint64(h[8:]) != ref.Partition || le.Uint64(h[16:]) != ref.ID {
		return Layout{}, fmt.Errorf("tsdbv2: extent identity mismatch in %s", path)
	}
	end := size - FooterSize
	off := int64(le.Uint64(h[56:]))
	length := le.Uint32(h[64:])
	if off < HeaderSize || off > end || end-off != int64(length) {
		return Layout{}, disk.ErrCorrupt
	}
	rawLen := le.Uint32(h[72:])
	if rawLen != 0 && (length == 0 || rawLen <= length || rawLen > DirectoryLimit) {
		return Layout{}, disk.ErrCorrupt
	}
	var foot [FooterSize]byte
	if _, err := f.ReadAt(foot[:], end); err != nil {
		return Layout{}, err
	}
	if string(foot[:4]) != Magic || le.Uint32(foot[28:]) != disk.CRC32C(foot[:28]) ||
		le.Uint64(foot[4:]) != uint64(off) || le.Uint32(foot[12:]) != length {
		return Layout{}, disk.ErrCorrupt
	}
	revision := le.Uint32(foot[20:])
	if (kind == Dynamic || kind == Structure) != (revision != 0) {
		return Layout{}, disk.ErrCorrupt
	}
	return Layout{Flush: h[7]&flagFlush != 0, ShortGroups: h[7]&flagShortGroups != 0, Kind: kind, SchemaRevision: revision, Rows: le.Uint64(h[24:]), Frames: le.Uint32(h[68:]),
		DirOff: off, DirLen: length, DirCRC: le.Uint32(foot[16:]), DirRawLen: rawLen}, nil
}

// RelocateHeader updates identity, clears the L0 flag and refreshes the checksum.
// The directory, frames, schema revision and format version stay byte-identical.
func RelocateHeader(h []byte, old archive.Ref, id uint64) error {
	le := binary.LittleEndian
	if len(h) != HeaderSize || string(h[:4]) != Magic || le.Uint32(h[76:]) != disk.CRC32C(h[:76]) || le.Uint64(h[8:]) != old.Partition || le.Uint64(h[16:]) != old.ID {
		return disk.ErrCorrupt
	}
	h[7] &^= flagFlush
	le.PutUint64(h[16:], id)
	le.PutUint32(h[76:], disk.CRC32C(h[:76]))
	return nil
}
