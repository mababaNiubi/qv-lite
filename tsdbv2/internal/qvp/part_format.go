// Package qvp 实现分区数据区的正文格式、帧、行组、索引和值列编码。
// archive 子包负责把完整数据区放进可追加的分区文件。
package qvp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

// QVP2 extent layout. Each frame carries whole row groups. The sparse
// directory holds one entry per group. All positions are extent-relative.
//
//	header 80 B: magic, version, codec, partition, id, rows, series range,
//	             time range, directory offset/length, frame count, crc
//	frames:     raw length u32 | compressed length u32 | raw crc u32 | codec u8 | payload
//	directory:  entries sorted by (series, timestamp), fields delta coded
//	footer 32 B: magic, directory offset/length/crc, crc
const (
	FrameLimit                 = 4 * FrameTarget
	MaxTextBytes               = FrameTarget
	Magic                      = "QVP2"
	PlainDirectoryVersion      = 2 // QVC columns, uncompressed directory
	CompressedDirectoryVersion = 3 // QVC columns, zstd directory with an explicit raw size
	FloatVersion               = 5 // contiguous value columns and aligned or periodic QVC ticks; v4 used explicit offsets
	TypedVersion               = 6 // byte 6 names the shared scalar QVC kind
	CompoundVersion            = 7 // compound column run; footer byte 20 holds schema revision (u32)
	HeaderSize                 = 80
	FrameHeaderSize            = 13
	FooterSize                 = 32
	PlainFrame                 = 0
	ZstdFrame                  = 1
	FlushGroupRows             = 512
	MergeGroupRows             = 4096
	GroupTarget                = 32 << 10 // a row group closes at this encoded size
	FrameTarget                = 64 << 10 // the compression unit
)

// ErrUnsupportedPartVersion leaves the file available to a compatible reader.
var ErrUnsupportedPartVersion = errors.New("tsdbv2: unsupported part version")

type Layout struct {
	SchemaRevision uint32
	Kind           columncodec.Kind
	Rows           uint64
	Frames         uint32
	DirOff         int64
	DirLen         uint32
	DirCRC         uint32
	DirRawLen      uint32 // zero for an uncompressed directory
}

func (l Layout) Header(ref archive.Ref, codec byte, d *Directory) []byte {
	h := make([]byte, HeaderSize)
	copy(h, Magic)
	h[4], h[5] = FloatVersion, codec
	if kind := ScalarKind(l.Kind); kind != columncodec.Float64 {
		h[4], h[6] = TypedVersion, byte(kind)
		if kind == Dynamic || kind == Structure {
			h[4] = CompoundVersion
		}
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
	// The magic, version and header checksum form the common QVP2 envelope.
	// Trust the version only after verifying it was read intact.
	if h[4] < PlainDirectoryVersion || h[4] > CompoundVersion {
		return Layout{}, fmt.Errorf("%w %d in %s", ErrUnsupportedPartVersion, h[4], path)
	}
	kind := columncodec.Float64
	if h[4] == CompoundVersion {
		kind = columncodec.Kind(h[6])
		if kind != Dynamic && kind != Structure {
			return Layout{}, fmt.Errorf("%w %d kind %d in %s", ErrUnsupportedPartVersion, h[4], kind, path)
		}
	}
	if h[4] == TypedVersion {
		kind = columncodec.Kind(h[6])
		if kind != columncodec.Int64 && kind != columncodec.Bool && kind != columncodec.String {
			return Layout{}, fmt.Errorf("%w %d kind %d in %s", ErrUnsupportedPartVersion, h[4], kind, path)
		}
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
	var rawLen uint32
	if h[4] >= CompressedDirectoryVersion {
		rawLen = le.Uint32(h[72:])
		if rawLen == 0 && h[4] == CompressedDirectoryVersion ||
			rawLen != 0 && (length == 0 || rawLen <= length || rawLen > DirectoryLimit) {
			return Layout{}, disk.ErrCorrupt
		}
	}
	var foot [FooterSize]byte
	if _, err := f.ReadAt(foot[:], end); err != nil {
		return Layout{}, err
	}
	if string(foot[:4]) != Magic || le.Uint32(foot[28:]) != disk.CRC32C(foot[:28]) ||
		le.Uint64(foot[4:]) != uint64(off) || le.Uint32(foot[12:]) != length {
		return Layout{}, disk.ErrCorrupt
	}
	var revision uint32
	if h[4] == CompoundVersion {
		revision = le.Uint32(foot[20:])
		if revision == 0 {
			return Layout{}, disk.ErrCorrupt
		}
	}
	return Layout{Kind: kind, SchemaRevision: revision, Rows: le.Uint64(h[24:]), Frames: le.Uint32(h[68:]),
		DirOff: off, DirLen: length, DirCRC: le.Uint32(foot[16:]), DirRawLen: rawLen}, nil
}
