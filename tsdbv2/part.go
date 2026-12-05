package tsdbv2

import (
	"encoding/binary"
	"os"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
)

// part is an immutable file. Everything but the file handle and the
// reference count is read-only after open.
type part struct {
	path         string
	id, pid      uint64
	f            *os.File
	dec          *zstd.Decoder
	dir          partDir
	dirOff       int64
	foff         []int64
	rows         uint64
	minTs, maxTs int64
	refs         atomic.Int32
	unlinked     atomic.Bool // retired by a commit; delete when the last reader leaves
}

func (s *partStore) open(ref partRef) (*part, error) {
	path := s.path(ref)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	p := &part{path: path, id: ref.id, pid: ref.pid, f: f, dec: s.decoder}
	if err := p.loadIndex(); err != nil {
		f.Close()
		return nil, err
	}
	return p, nil
}

func (p *part) loadIndex() error {
	layout, err := readPartLayout(p.f)
	if err != nil {
		return err
	}
	data := make([]byte, layout.dirLen)
	if _, err := p.f.ReadAt(data, layout.dirOff); err != nil {
		return err
	}
	if crc32c(data) != layout.dirCRC {
		return errCorrupt
	}
	lengths, err := decodeDirectory(data, &p.dir)
	if err != nil {
		return err
	}
	if len(lengths) != int(layout.frames) {
		return errCorrupt
	}
	if err := p.dir.validateFrames(len(lengths)); err != nil {
		return err
	}
	p.foff = make([]int64, len(lengths))
	off := int64(partHeaderSize)
	for i, length := range lengths {
		if length < 0 || off > layout.dirOff-partFrameHeader-int64(length) {
			return errCorrupt
		}
		p.foff[i] = off
		off += partFrameHeader + int64(length)
	}
	if off != layout.dirOff {
		return errCorrupt
	}
	p.dirOff, p.rows = layout.dirOff, layout.rows
	p.minTs, p.maxTs = p.dir.timeRange()
	return nil
}

// readBuf is what one query reads parts with: the compressed and the raw
// bytes of the frame being read, and the scratch the row groups decode
// into. A read allocates nothing once the buffers have grown, and a
// query that reads many frames reuses them from frame to frame.
type readBuf struct {
	comp, raw []byte
	rows      scratchRows
}

var readBufs = sync.Pool{New: func() any { return new(readBuf) }}

// frame reads frame i into b.raw and returns it. The frame's header and
// its compressed bytes are read in one call: the header says how long the
// payload is, so header and payload are read together into b.comp.
func (p *part) frame(i int, b *readBuf) ([]byte, error) {
	if i < 0 || i >= len(p.foff) {
		return nil, errCorrupt
	}
	off := p.foff[i]
	if off < partHeaderSize || off+partFrameHeader > p.dirOff {
		return nil, errCorrupt
	}
	// The directory holds every frame's compressed length, so the end of
	// this frame is known: it is the next frame's offset, or the
	// directory's.
	end := p.dirOff
	if i+1 < len(p.foff) {
		end = p.foff[i+1]
	}
	n := end - off
	if n < partFrameHeader || n > 1<<20 {
		// A frame is at most 64 KiB before compression; a corrupt length
		// must not make the read allocate by the gigabyte.
		return nil, errCorrupt
	}
	if cap(b.comp) < int(n) {
		b.comp = make([]byte, n)
	}
	b.comp = b.comp[:n]
	if _, err := p.f.ReadAt(b.comp, off); err != nil {
		return nil, err
	}
	rawLen := int64(binary.LittleEndian.Uint32(b.comp[0:]))
	compLen := int64(binary.LittleEndian.Uint32(b.comp[4:]))
	if compLen < 0 || rawLen < 0 || rawLen > 4*defaultFrameRaw || compLen > int64(len(b.comp))-partFrameHeader ||
		off+partFrameHeader+compLen > p.dirOff {
		return nil, errCorrupt
	}
	comp := b.comp[partFrameHeader : partFrameHeader+compLen : partFrameHeader+compLen]
	var raw []byte
	var err error
	switch b.comp[12] {
	case codecZstd:
		raw, err = p.dec.DecodeAll(comp, b.raw[:0])
	case codecNone:
		raw = append(b.raw[:0], comp...)
	default:
		err = errCorrupt
	}
	if err != nil {
		return nil, err
	}
	b.raw = raw[:0:cap(raw)]
	if int64(len(raw)) != rawLen || crc32c(raw) != binary.LittleEndian.Uint32(b.comp[8:]) {
		return nil, errCorrupt
	}
	return raw, nil
}

func (p *part) close() error {
	if p.f == nil {
		return nil
	}
	err := p.f.Close()
	p.f = nil
	return err
}

// release drops one reference. The last one closes the file and, when the
// part was retired, deletes it: a file is never deleted while a reader has
// it open.
func (p *part) release() {
	if p.refs.Add(-1) != 0 {
		return
	}
	p.close()
	if p.unlinked.Load() {
		os.Remove(p.path)
	}
}
