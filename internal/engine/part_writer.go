package engine

import (
	"fmt"

	"github.com/mababaNiubi/qv-lite/internal/qvp"
	"github.com/mababaNiubi/qv-lite/internal/qvp/archive"
)

// partWriter 暂存单个待提交数据区（QVP2）：按有序 (sid, ts) 逐行攒行组、封帧、压缩并写入底层输出。
// 普通刷盘写归档镜像 Image（<=4 MiB 留内存）；合并写 archive.DirectWriter（懒创建直写新 .qvp，消除 .tmp 双写）。
// finish 补齐稀疏目录、文件尾和文件头；seal 提交并把内存目录直接交给只读 part（无需重读磁盘索引）。
//
// 封帧与压缩策略：
//   - 普通刷盘且组内 run < 16 时帧目标 16 KiB（减小短序列查询读放大），其余及合并时帧目标 64 KiB。
//   - 自适应 Zstd：从默认档起步；若上一帧原长 >= 4 KiB 且节省字节 < 1/16，则切换快速档。
//   - 压缩后不比原样更小（含打平）时直接存原样载荷（PlainFrame），避免无收益解压。
type partWriter struct {
	rawRows         uint64
	schemaRevision  uint32
	store           *partStore
	pool            *compressPool
	pid, id         uint64
	image           *archive.Image
	direct          *archive.DirectWriter
	activateArchive bool // true 时允许后续同分区 L0 追加到该新归档；分层合并产物置 false
	groupRows       int
	lastEnd         int64
	merged          bool
	pos             int64
	raw             []byte // 当前尚未封帧压缩的原始字节
	comp            []byte
	fastFrame       bool // 上一帧原长 >= 4 KiB 且外层压缩节省不足 1/16，本帧先切快速档
	compLens        []int32
	frames          int
	g               qvp.Group
	text            payloadRunBuffer
	rows            uint64
	dir             qvp.Directory
	layout          qvp.Layout
	err             error
}

func (pw *partWriter) write(p []byte) {
	if pw.err != nil {
		return
	}
	var (
		n   int
		err error
	)
	if pw.direct != nil {
		n, err = pw.direct.Write(p)
	} else {
		n, err = pw.image.Write(p)
	}
	pw.pos += int64(n)
	pw.err = err
}

func (pw *partWriter) groupRoom() int {
	if pw.g.Rows() >= pw.groupRows || pw.g.RawLen() >= qvp.GroupTarget || pw.g.Short() && pw.g.RawLen() >= 16<<10 {
		pw.closeGroup()
	}
	return pw.groupRows - pw.g.Rows()
}

// addRawValues 将已校验过的稠密长段 QVC 字节直接追加进当前行组；
// 若当前行组已非空且容不下该段，先封组确保行数绝不超过 pw.groupRows。
func (pw *partWriter) addRawValues(sid uint32, ts []int64, rawVals []byte) {
	if pw.g.Rows() > 0 && (pw.g.Rows()+len(ts) > pw.groupRows || pw.g.RawLen()+len(rawVals) > qvp.GroupTarget) {
		pw.closeGroup()
	}
	pw.rawRows += uint64(len(ts))
	if err := pw.g.AddRawValues(sid, ts, rawVals); err != nil {
		pw.err = errCorrupt
	}
}

// addMemRows 只把能放进当前行组的那一段行转置到暂存切片（AddStoredWords 会在返回前消费或复制这两列）。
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
		if err := pw.g.AddStoredWords(sid, ts, val); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// closeGroup 把当前行组追加进待压缩帧 raw；若会超过帧目标大小则先发出上一帧。
func (pw *partWriter) closeGroup() {
	g := &pw.g
	if g.Runs() == 0 {
		return
	}
	target := qvp.FrameTarget
	if g.Short() {
		pw.layout.ShortGroups = true
	}
	if g.Short() || !pw.merged && g.Runs() < 16 {
		target = 16 << 10
	}
	if len(pw.raw) > 0 && len(pw.raw)+g.RawLen() > target {
		pw.emitFrame()
	}
	sidLo, sidHi, tsLo, tsHi := g.Bounds()
	first, last := g.EdgeTimes()
	if pw.dir.N > 0 {
		prev := pw.dir.SidHi[pw.dir.N-1]
		if (sidLo < prev || sidLo == prev && first <= pw.lastEnd) && pw.err == nil {
			pw.err = errCorrupt
		}
	}
	pw.lastEnd = last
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
	pw.frames++ // 目录项按提交顺序编号，即便启用了并发压缩池也严格保序
	if pw.pool != nil {
		pw.raw = pw.pool.submit(pw, pw.raw)
		return
	}
	pw.comp = pw.store.compress(pw.raw, pw.comp[:0], pw.fastFrame)
	pw.writeFrame(pw.raw, pw.comp)
	pw.raw = pw.raw[:0]
}

func (pw *partWriter) writeFrame(raw, comp []byte) {
	// 相邻行组通常数值分布接近，但仍逐帧尝试压缩，一旦序列切换立刻能省空间。
	pw.fastFrame = len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/16
	codec := byte(qvp.ZstdFrame)
	if len(comp) >= len(raw) {
		comp, codec = raw, qvp.PlainFrame
	}
	hdr := qvp.FrameHeader(raw, comp, codec)
	pw.compLens = append(pw.compLens, int32(len(comp)))
	pw.write(hdr[:])
	pw.write(comp)
}

// finish 刷完暂存载荷、最后行组与压缩任务，写出稀疏目录、文件尾并回填文件头。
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
		pw.layout = qvp.Layout{Flush: !pw.merged, ShortGroups: pw.layout.ShortGroups, Kind: pw.store.kind, SchemaRevision: pw.schemaRevision, Rows: pw.rows, Frames: uint32(pw.frames),
			DirOff: pw.pos, DirLen: uint32(len(dir)), DirCRC: crc32c(dir), DirRawLen: rawLen}
		pw.write(dir)
		pw.write(pw.layout.Footer())
		if pw.err == nil {
			header := pw.layout.Header(partRef{ID: pw.id, Partition: pw.pid}, byte(qvp.ZstdFrame), &pw.dir)
			if pw.direct != nil {
				pw.err = pw.direct.PatchHeader(header)
			} else {
				pw.err = pw.image.PatchHeader(header)
			}
		}
	}
	return pw.err
}

func (pw *partWriter) abort() {
	if pw.pool != nil {
		pw.pool.drain()
	}
	if pw.direct != nil {
		pw.direct.Close()
		return
	}
	pw.image.Close()
}

func (pw *partWriter) seal() (*part, error) {
	ref := partRef{ID: pw.id, Partition: pw.pid}
	var (
		span archive.Span
		err  error
	)
	if pw.direct != nil {
		span, err = pw.direct.Commit(true, pw.activateArchive)
	} else {
		span, err = pw.store.archives.Append(ref, pw.image, pw.merged, true)
	}
	if err != nil {
		return nil, err
	}
	if pw.direct == nil {
		if err := pw.image.Close(); err != nil {
			return nil, err
		}
	}
	// 写入已结束，直接把内存里的稀疏目录交给不可变 part，读者首次读数据帧时再懒打开归档文件。
	p := pw.store.archivedPart(ref, span)
	p.dir = pw.dir
	if err := p.indexFrames(pw.layout, pw.compLens); err != nil {
		return nil, err
	}
	return p, nil
}
