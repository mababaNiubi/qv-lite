package engine

import (
	"fmt"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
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
	g              qvp.Group
	text           textRunBuffer
	rows           uint64
	dir            qvp.Directory
	layout         qvp.Layout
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
	if pw.g.Rows() >= pw.groupRows || pw.g.RawLen() >= qvp.GroupTarget {
		pw.closeGroup()
	}
	return pw.groupRows - pw.g.Rows()
}

// addMemRows transposes just the rows that will go into the next group.
// addRun on the group consumes both columns before either is reused.
func (pw *partWriter) addMemRows(sid uint32, rows []row, buf *flushScratch, source []string) error {
	if qvp.VariablePayload(pw.store.kind) {
		return pw.addMemText(sid, rows, buf, source)
	}
	for len(rows) > 0 {
		n := min(len(rows), pw.groupRoom())
		ts, val := buf.TS[:n], buf.val[:n]
		for i, r := range rows[:n] {
			ts[i], val[i] = r.TS, r.Word
		}
		if err := pw.g.AddWords(sid, ts, val); err != nil {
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
	if g.Runs() == 0 {
		return
	}
	target := qvp.FrameTarget
	if !pw.merged && g.Runs() < 16 {
		target = 16 << 10
	}
	if len(pw.raw) > 0 && len(pw.raw)+g.RawLen() > target {
		pw.emitFrame()
	}
	sidLo, sidHi, tsLo, tsHi := g.Bounds()
	rows := g.Rows()
	off, n := g.AppendTo(&pw.raw)
	pw.dir.Add(sidLo, sidHi, tsLo, tsHi, rows, pw.frames, off, n)
	pw.rows += uint64(rows)
}

func (pw *partWriter) emitFrame() {
	if len(pw.raw) == 0 {
		return
	}
	if len(pw.raw) > qvp.FrameLimit {
		pw.err = fmt.Errorf("tsdbv2: frame of %d bytes exceeds reader limit %d", len(pw.raw), qvp.FrameLimit)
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
		comp, codec = raw, qvp.PlainFrame
	}
	hdr := qvp.FrameHeader(raw, comp, codec)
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
		pw.layout = qvp.Layout{Kind: pw.store.kind, SchemaRevision: pw.schemaRevision, Rows: pw.rows, Frames: uint32(pw.frames),
			DirOff: pw.pos, DirLen: uint32(len(dir)), DirCRC: crc32c(dir), DirRawLen: rawLen}
		pw.write(dir)
		pw.write(pw.layout.Footer())
		if pw.err == nil {
			header := pw.layout.Header(partRef{ID: pw.id, Partition: pw.pid}, pw.store.frameCodec(), &pw.dir)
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
