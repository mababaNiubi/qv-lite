package engine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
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
	partMagic           = "QVP2"
	plainDirVersion     = 2 // QVC columns, uncompressed directory
	zstdDirVersion      = 3 // QVC columns, zstd directory with an explicit raw size
	partVersion         = 5 // contiguous value columns and aligned or periodic QVC ticks; v4 used explicit offsets
	typedPartVersion    = 6 // byte 6 names the shared scalar QVC kind
	compoundPartVersion = 7 // compound column run; footer byte 20 holds schema revision (u32)
	partHeaderSize      = 80
	partFrameHeader     = 13
	partFooterSize      = 32
	codecNone           = 0
	codecZstd           = 1
	flushGroupRows      = 512
	defaultGroupRows    = 4096
	defaultGroupRaw     = 32 << 10 // a row group closes at this encoded size
	defaultFrameRaw     = 64 << 10 // the compression unit
)

// ErrUnsupportedPartVersion leaves the file available to a compatible reader.
var ErrUnsupportedPartVersion = errors.New("tsdbv2: unsupported part version")

type partLayout struct {
	schemaRevision uint32
	kind           columncodec.Kind
	rows           uint64
	frames         uint32
	dirOff         int64
	dirLen         uint32
	dirCRC         uint32
	dirRawLen      uint32 // zero for an uncompressed directory
}

func (l partLayout) header(ref partRef, codec byte, d *partDir) []byte {
	h := make([]byte, partHeaderSize)
	copy(h, partMagic)
	h[4], h[5] = partVersion, codec
	if kind := scalarKind(l.kind); kind != columncodec.Float64 {
		h[4], h[6] = typedPartVersion, byte(kind)
		if kind == compoundDynamic || kind == compoundStructure {
			h[4] = compoundPartVersion
		}
	}
	le := binary.LittleEndian
	le.PutUint64(h[8:], ref.Partition)
	le.PutUint64(h[16:], ref.ID)
	le.PutUint64(h[24:], l.rows)
	if d.n > 0 {
		lo, hi := d.timeRange()
		le.PutUint32(h[32:], d.sidLo[0])
		le.PutUint32(h[36:], d.sidHi[d.n-1])
		le.PutUint64(h[40:], uint64(lo))
		le.PutUint64(h[48:], uint64(hi))
	}
	le.PutUint64(h[56:], uint64(l.dirOff))
	le.PutUint32(h[64:], l.dirLen)
	le.PutUint32(h[68:], l.frames)
	le.PutUint32(h[72:], l.dirRawLen)
	le.PutUint32(h[76:], crc32c(h[:76]))
	return h
}

func (l partLayout) footer() []byte {
	f := make([]byte, partFooterSize)
	copy(f, partMagic)
	le := binary.LittleEndian
	le.PutUint64(f[4:], uint64(l.dirOff))
	le.PutUint32(f[12:], l.dirLen)
	le.PutUint32(f[16:], l.dirCRC)
	le.PutUint32(f[20:], l.schemaRevision)
	le.PutUint32(f[28:], crc32c(f[:28]))
	return f
}

func readPartLayout(f io.ReaderAt, size int64, path string, ref partRef) (partLayout, error) {
	var h [partHeaderSize]byte
	if _, err := f.ReadAt(h[:], 0); err != nil {
		return partLayout{}, err
	}
	le := binary.LittleEndian
	if string(h[:4]) != partMagic || le.Uint32(h[76:]) != crc32c(h[:76]) {
		return partLayout{}, errCorrupt
	}
	// The magic, version and header checksum form the common QVP2 envelope.
	// Trust the version only after verifying it was read intact.
	if h[4] < plainDirVersion || h[4] > compoundPartVersion {
		return partLayout{}, fmt.Errorf("%w %d in %s", ErrUnsupportedPartVersion, h[4], path)
	}
	kind := columncodec.Float64
	if h[4] == compoundPartVersion {
		kind = columncodec.Kind(h[6])
		if kind != compoundDynamic && kind != compoundStructure {
			return partLayout{}, fmt.Errorf("%w %d kind %d in %s", ErrUnsupportedPartVersion, h[4], kind, path)
		}
	}
	if h[4] == typedPartVersion {
		kind = columncodec.Kind(h[6])
		if kind != columncodec.Int64 && kind != columncodec.Bool && kind != columncodec.String {
			return partLayout{}, fmt.Errorf("%w %d kind %d in %s", ErrUnsupportedPartVersion, h[4], kind, path)
		}
	}
	if le.Uint64(h[8:]) != ref.Partition || le.Uint64(h[16:]) != ref.ID {
		return partLayout{}, fmt.Errorf("tsdbv2: extent identity mismatch in %s", path)
	}
	end := size - partFooterSize
	off := int64(le.Uint64(h[56:]))
	length := le.Uint32(h[64:])
	if off < partHeaderSize || off > end || end-off != int64(length) {
		return partLayout{}, errCorrupt
	}
	var rawLen uint32
	if h[4] >= zstdDirVersion {
		rawLen = le.Uint32(h[72:])
		if rawLen == 0 && h[4] == zstdDirVersion ||
			rawLen != 0 && (length == 0 || rawLen <= length || rawLen > maxCompressedDirectoryRaw) {
			return partLayout{}, errCorrupt
		}
	}
	var foot [partFooterSize]byte
	if _, err := f.ReadAt(foot[:], end); err != nil {
		return partLayout{}, err
	}
	if string(foot[:4]) != partMagic || le.Uint32(foot[28:]) != crc32c(foot[:28]) ||
		le.Uint64(foot[4:]) != uint64(off) || le.Uint32(foot[12:]) != length {
		return partLayout{}, errCorrupt
	}
	var revision uint32
	if h[4] == compoundPartVersion {
		revision = le.Uint32(foot[20:])
		if revision == 0 {
			return partLayout{}, errCorrupt
		}
	}
	return partLayout{kind: kind, schemaRevision: revision, rows: le.Uint64(h[24:]), frames: le.Uint32(h[68:]),
		dirOff: off, dirLen: length, dirCRC: le.Uint32(foot[16:]), dirRawLen: rawLen}, nil
}
