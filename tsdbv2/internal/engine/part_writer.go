package engine

import (
	"encoding/binary"
	"fmt"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine/archive"
)

// partWriter 暂存一个数据区，按有序序列攒行组和帧。
// finish 补齐索引和校验，seal 将字节追加到分区文件并把目录移交给只读 part。
type partWriter struct {
	schemaRevision uint32
	store          *partStore
	pool           *compressPool
	pid, id        uint64
	image          *archive.Image
	groupRows      int
	merged         bool
	pos            int64
	raw            []byte // current frame, before compression
	comp           []byte
	fastFrame      bool // previous completed frame saved less than 1/16 at the outer layer
	compLens       []int32
	frames         int
	g              groupBuilder
	text           textRunBuffer
	rows           uint64
	dir            partDir
	layout         partLayout
	err            error
}

func (pw *partWriter) write(p []byte) {
	if pw.err != nil {
		return
	}
	n, err := pw.image.Write(p)
	pw.pos += int64(n)
	pw.err = err
}

func (pw *partWriter) groupRoom() int {
	if pw.g.rows >= pw.groupRows || pw.g.rawLen() >= defaultGroupRaw {
		pw.closeGroup()
	}
	return pw.groupRows - pw.g.rows
}

// addMemRows transposes just the rows that will go into the next group.
// addRun on the group consumes both columns before either is reused.
func (pw *partWriter) addMemRows(sid uint32, rows []row, buf *flushScratch, source []string) error {
	if variablePayload(pw.store.kind) {
		return pw.addMemText(sid, rows, buf, source)
	}
	for len(rows) > 0 {
		n := min(len(rows), pw.groupRoom())
		ts, val := buf.ts[:n], buf.val[:n]
		for i, r := range rows[:n] {
			ts[i], val[i] = r.ts, r.word
		}
		if err := pw.g.addWords(sid, ts, val); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// closeGroup appends the row group to the current frame, opening a new
// frame first when it would not fit.
func (pw *partWriter) closeGroup() {
	g := &pw.g
	if g.runs == 0 {
		return
	}
	target := defaultFrameRaw
	if !pw.merged && g.runs < 16 {
		target = 16 << 10
	}
	if len(pw.raw) > 0 && len(pw.raw)+g.rawLen() > target {
		pw.emitFrame()
	}
	rows := g.rows
	sidLo, sidHi, tsLo, tsHi := g.sidLo, g.sidHi, g.tsLo, g.tsHi
	off, n := g.appendTo(&pw.raw)
	pw.dir.add(sidLo, sidHi, tsLo, tsHi, rows, pw.frames, off, n)
	pw.rows += uint64(rows)
}

func (pw *partWriter) emitFrame() {
	if len(pw.raw) == 0 {
		return
	}
	if len(pw.raw) > maxPartFrameRaw {
		pw.err = fmt.Errorf("tsdbv2: frame of %d bytes exceeds reader limit %d", len(pw.raw), maxPartFrameRaw)
		pw.raw = pw.raw[:0]
		return
	}
	pw.frames++ // directory entries use submission order, even while earlier jobs are in flight
	if pw.pool != nil {
		pw.raw = pw.pool.submit(pw, pw.raw)
		return
	}
	pw.comp = pw.store.compress(pw.raw, pw.comp[:0], pw.fastFrame)
	pw.writeFrame(pw.raw, pw.comp)
	pw.raw = pw.raw[:0]
}

func (pw *partWriter) writeFrame(raw, comp []byte) {
	// Nearby row groups usually have a similar value distribution. Still
	// compress each frame, so a change of series can immediately save space.
	pw.fastFrame = len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/16
	codec := pw.store.frameCodec()
	if len(comp) >= len(raw) {
		comp, codec = raw, codecNone
	}
	var hdr [partFrameHeader]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(len(raw)))
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(comp)))
	binary.LittleEndian.PutUint32(hdr[8:], crc32c(raw))
	hdr[12] = codec
	pw.compLens = append(pw.compLens, int32(len(comp)))
	pw.write(hdr[:])
	pw.write(comp)
}

// finish completes the extent before publishing its bytes to the archive.
func (pw *partWriter) finish() error {
	if err := pw.flushText(); err != nil {
		return err
	}
	pw.closeGroup()
	if len(pw.raw) > 0 {
		pw.emitFrame()
	}
	if pw.pool != nil {
		pw.pool.drain()
	}
	if pw.err == nil {
		dir, rawLen := pw.store.storeDirectory(&pw.dir, pw.compLens)
		pw.layout = partLayout{kind: pw.store.kind, schemaRevision: pw.schemaRevision, rows: pw.rows, frames: uint32(pw.frames),
			dirOff: pw.pos, dirLen: uint32(len(dir)), dirCRC: crc32c(dir), dirRawLen: rawLen}
		pw.write(dir)
		pw.write(pw.layout.footer())
		if pw.err == nil {
			header := pw.layout.header(partRef{ID: pw.id, Partition: pw.pid}, pw.store.frameCodec(), &pw.dir)
			pw.err = pw.image.PatchHeader(header)
		}
	}
	return pw.err
}

func (pw *partWriter) abort() {
	if pw.pool != nil {
		pw.pool.drain()
	}
	pw.image.Close()
}

func (pw *partWriter) seal() (*part, error) {
	ref := partRef{ID: pw.id, Partition: pw.pid}
	span, err := pw.store.archives.Append(ref, pw.image, pw.merged, pw.store.durable)
	if err != nil {
		return nil, err
	}
	if err := pw.image.Close(); err != nil {
		return nil, err
	}
	// The writer is finished. Its directory is now owned by the immutable
	// part, and readers open the archive lazily at their first data frame.
	p := pw.store.archivedPart(ref, span)
	p.dir = pw.dir
	if err := p.indexFrames(pw.layout, pw.compLens); err != nil {
		return nil, err
	}
	return p, nil
}
