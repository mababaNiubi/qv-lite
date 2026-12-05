package tsdbv2

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
)

// Part file layout. The header is fixed size; frames, each at most 64 KiB
// before compression, carry whole row groups; the directory is a sparse
// index with one entry per row group.
//
//	header 80 B: magic, version, codec, partition, id, rows, series range,
//	             time range, directory offset/length, frame count, crc
//	frames:     raw length u32 | compressed length u32 | raw crc u32 | codec u8 | payload
//	directory:  entries sorted by (series, timestamp), fields delta coded
//	footer 32 B: magic, directory offset/length/crc, crc
const (
	partMagic        = "QVP2"
	partVersion      = 1
	partHeaderSize   = 80
	partFrameHeader  = 13
	partFooterSize   = 32
	codecNone        = 0
	codecZstd        = 1
	defaultGroupRows = 4096
	defaultGroupRaw  = 32 << 10 // a row group closes at this encoded size
	defaultFrameRaw  = 64 << 10 // the compression unit
)

// ErrUnsupportedPartVersion leaves the file available to a compatible reader.
var ErrUnsupportedPartVersion = errors.New("tsdbv2: unsupported part version")

type partLayout struct {
	rows   uint64
	frames uint32
	dirOff int64
	dirLen uint32
	dirCRC uint32
}

func (l partLayout) header(ref partRef, codec byte, d *partDir) []byte {
	h := make([]byte, partHeaderSize)
	copy(h, partMagic)
	h[4], h[5] = partVersion, codec
	le := binary.LittleEndian
	le.PutUint64(h[8:], ref.pid)
	le.PutUint64(h[16:], ref.id)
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
	le.PutUint32(f[28:], crc32c(f[:28]))
	return f
}

func readPartLayout(f *os.File) (partLayout, error) {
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
	if h[4] != partVersion {
		return partLayout{}, fmt.Errorf("%w %d in %s", ErrUnsupportedPartVersion, h[4], f.Name())
	}
	st, err := f.Stat()
	if err != nil {
		return partLayout{}, err
	}
	end := st.Size() - partFooterSize
	off := int64(le.Uint64(h[56:]))
	length := le.Uint32(h[64:])
	if off < partHeaderSize || off > end || end-off != int64(length) {
		return partLayout{}, errCorrupt
	}
	var foot [partFooterSize]byte
	if _, err := f.ReadAt(foot[:], end); err != nil {
		return partLayout{}, err
	}
	if string(foot[:4]) != partMagic || le.Uint32(foot[28:]) != crc32c(foot[:28]) ||
		le.Uint64(foot[4:]) != uint64(off) || le.Uint32(foot[12:]) != length {
		return partLayout{}, errCorrupt
	}
	return partLayout{rows: le.Uint64(h[24:]), frames: le.Uint32(h[68:]),
		dirOff: off, dirLen: length, dirCRC: le.Uint32(foot[16:])}, nil
}

type partDir struct {
	n                  int
	sidLo, sidHi       []uint32
	tsLo, tsHi         []int64
	rows               []int32
	frame, off, rawLen []int32
}

func (d *partDir) timeRange() (lo, hi int64) {
	if d.n == 0 {
		return 0, 0
	}
	lo, hi = d.tsLo[0], d.tsHi[0]
	for i := 1; i < d.n; i++ {
		lo = min(lo, d.tsLo[i])
		hi = max(hi, d.tsHi[i])
	}
	return lo, hi
}

// QVP2 packs whole groups consecutively, restarting their raw offsets at
// zero in each frame. Early parallel writers recorded the count of completed
// frames, which could lag submission. The offsets and frame count on disk
// still identify every group. Resolve those ordinals in memory on open.
func (d *partDir) resolveFrames(count int) error {
	frame := -1
	var next int64
	for i := range d.n {
		off, size := int64(d.off[i]), int64(d.rawLen[i])
		if off == 0 {
			frame++
			next = 0
		}
		if frame < 0 || frame >= count || off != next || size <= 0 || off+size > 4*defaultFrameRaw ||
			d.frame[i] < 0 || int(d.frame[i]) > frame {
			return errCorrupt
		}
		d.frame[i] = int32(frame)
		next = off + size
	}
	if frame+1 != count {
		return errCorrupt
	}
	return nil
}

func (d *partDir) add(sidLo, sidHi uint32, tsLo, tsHi int64, rows, frame, off, rawLen int) {
	d.sidLo = append(d.sidLo, sidLo)
	d.sidHi = append(d.sidHi, sidHi)
	d.tsLo = append(d.tsLo, tsLo)
	d.tsHi = append(d.tsHi, tsHi)
	d.rows = append(d.rows, int32(rows))
	d.frame = append(d.frame, int32(frame))
	d.off = append(d.off, int32(off))
	d.rawLen = append(d.rawLen, int32(rawLen))
	d.n++
}

func encodeDirectory(d *partDir, compLens []int32) []byte {
	buf := make([]byte, 0, 16*d.n+8*len(compLens)+16)
	buf = binary.AppendUvarint(buf, uint64(d.n))
	var pSidLo, pSidHi uint32
	var pTsLo, pTsHi int64
	var pFrame int32
	for i := 0; i < d.n; i++ {
		buf = binary.AppendUvarint(buf, uint64(d.sidLo[i]-pSidLo))
		buf = binary.AppendUvarint(buf, uint64(d.sidHi[i]-pSidHi))
		buf = binary.AppendVarint(buf, d.tsLo[i]-pTsLo)
		buf = binary.AppendVarint(buf, d.tsHi[i]-pTsHi)
		buf = binary.AppendUvarint(buf, uint64(d.rows[i]))
		buf = binary.AppendUvarint(buf, uint64(d.frame[i]-pFrame))
		buf = binary.AppendUvarint(buf, uint64(d.off[i]))
		buf = binary.AppendUvarint(buf, uint64(d.rawLen[i]))
		pSidLo, pSidHi, pTsLo, pTsHi, pFrame = d.sidLo[i], d.sidHi[i], d.tsLo[i], d.tsHi[i], d.frame[i]
	}
	buf = binary.AppendUvarint(buf, uint64(len(compLens)))
	for _, c := range compLens {
		buf = binary.AppendUvarint(buf, uint64(c))
	}
	return buf
}

// decodeDirectory parses the directory and returns the compressed length of
// every frame, from which the frame offsets follow.
func decodeDirectory(buf []byte, d *partDir) ([]int32, error) {
	n, k := binary.Uvarint(buf)
	if k <= 0 || n > uint64(len(buf)) {
		return nil, errCorrupt
	}
	buf = buf[k:]
	*d = partDir{
		n:      int(n),
		sidLo:  make([]uint32, 0, n),
		sidHi:  make([]uint32, 0, n),
		tsLo:   make([]int64, 0, n),
		tsHi:   make([]int64, 0, n),
		rows:   make([]int32, 0, n),
		frame:  make([]int32, 0, n),
		off:    make([]int32, 0, n),
		rawLen: make([]int32, 0, n),
	}
	u := func() (uint64, bool) {
		v, m := binary.Uvarint(buf)
		if m <= 0 {
			return 0, false
		}
		buf = buf[m:]
		return v, true
	}
	z := func() (int64, bool) {
		v, m := binary.Varint(buf)
		if m <= 0 {
			return 0, false
		}
		buf = buf[m:]
		return v, true
	}
	var sidLo, sidHi, frame uint64
	var tsLo, tsHi int64
	for i := uint64(0); i < n; i++ {
		a, ok1 := u()
		b, ok2 := u()
		c, ok3 := z()
		e, ok4 := z()
		rows, ok5 := u()
		fr, ok6 := u()
		off, ok7 := u()
		rl, ok8 := u()
		if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7 && ok8) {
			return nil, errCorrupt
		}
		sidLo += a
		sidHi += b
		tsLo += c
		tsHi += e
		frame += fr
		d.sidLo = append(d.sidLo, uint32(sidLo))
		d.sidHi = append(d.sidHi, uint32(sidHi))
		d.tsLo = append(d.tsLo, tsLo)
		d.tsHi = append(d.tsHi, tsHi)
		d.rows = append(d.rows, int32(rows))
		d.frame = append(d.frame, int32(frame))
		d.off = append(d.off, int32(off))
		d.rawLen = append(d.rawLen, int32(rl))
	}
	count, k := binary.Uvarint(buf)
	if k <= 0 || count > uint64(len(buf)) {
		return nil, errCorrupt
	}
	buf = buf[k:]
	compLens := make([]int32, 0, count)
	for i := uint64(0); i < count; i++ {
		v, ok := u()
		if !ok {
			return nil, errCorrupt
		}
		compLens = append(compLens, int32(v))
	}
	return compLens, nil
}
