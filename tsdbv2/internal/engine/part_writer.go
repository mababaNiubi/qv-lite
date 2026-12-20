package engine

import (
	"fmt"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

// partWriter 暂存单个待提交数据区（QVP2）：按有序 (sid, ts) 逐行攒行组、封帧、压缩并写入归档镜像 Image。
// finish 补齐稀疏目录、文件尾和文件头；seal 追加进 .qvp 并把内存目录直接交给只读 part（无需重读磁盘索引）。
//
// 封帧与压缩策略：
//   - 普通刷盘且组内 run < 16 时帧目标 16 KiB（减小短序列查询读放大），其余及合并时帧目标 64 KiB。
//   - 自适应 Zstd：从默认档起步；若上一帧原长 >= 4 KiB 且节省字节 < 1/16，则切换快速档。
//   - 压缩后不比原样更小（含打平）时直接存原样载荷（PlainFrame），避免无收益解压。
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
	text           payloadRunBuffer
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
		return pw.addMemPayload(sid, rows, buf, source)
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
	if err := pw.flushPayload(); err != nil {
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
	span, err := pw.store.archives.Append(ref, pw.image, pw.merged, true)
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
