package engine

import (
	"fmt"
	"io"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/qvp"
	"github.com/mababaNiubi/qv-lite/internal/qvp/archive"
)

// part 是单个带稀疏目录索引的不可变 QVP2 数据区（在归档包 qvp/archive 中又称 extent）。
//
// 生命周期：
//   partWriter.seal 或 partStore.open 创建 → 挂入 snapshot（refs++）
//     → 被合并或过期换下时置 unlinked=true → 最后一个引用它的快照释放（refs 归零）时调 archives.Retire 物理退休。
//
// 注意：p.f 的读写偏移均从该 part 正文第 0 字节起算，真实归档文件偏移由 archive.Span 封装约束。
type part struct {
	rawRows      uint64 // 只用于本次合并提交的值列直搬统计
	flushOutput  bool
	shortGroups  bool
	kind         columncodec.Kind
	path         string
	id, pid, seq uint64 // seq 为 MANIFEST 持久化的逻辑顺序号（异步合并按 seq desc, id desc 判新旧）
	f            io.ReaderAt
	size         int64
	store        *partStore
	dec          *zstd.Decoder
	dir          qvp.Directory
	dirOff       int64
	foff         []int64
	rows         uint64
	minTs, maxTs int64
	refs         atomic.Int32
	unlinked     atomic.Bool // 已被提交移出当前读视图，等最后一个旧读者退出后再退休
}

func (s *partStore) open(ref partRef) (*part, error) {
	if span, ok := s.archives.Lookup(ref); ok {
		return s.openSpan(ref, span)
	}
	return nil, s.archives.Missing(ref)
}

func (s *partStore) archivedPart(ref partRef, span archive.Span) *part {
	return &part{path: span.Path(), id: ref.ID, pid: ref.Partition, f: span.Reader(), size: span.Size(), dec: s.decoder, store: s}
}

func (s *partStore) openSpan(ref partRef, span archive.Span) (*part, error) {
	p := s.archivedPart(ref, span)
	if err := p.loadIndex(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *part) loadIndex() error {
	layout, err := qvp.ReadLayout(p.f, p.size, p.path, partRef{ID: p.id, Partition: p.pid})
	if err != nil {
		return err
	}
	data := make([]byte, layout.DirLen)
	if _, err := p.f.ReadAt(data, layout.DirOff); err != nil {
		return err
	}
	if crc32c(data) != layout.DirCRC {
		return errCorrupt
	}
	if layout.DirRawLen > 0 {
		data, err = p.dec.DecodeAll(data, nil)
		if err != nil || len(data) != int(layout.DirRawLen) {
			return errCorrupt
		}
	}
	lengths, err := qvp.DecodeDirectory(data, &p.dir)
	if err != nil {
		return err
	}
	return p.indexFrames(layout, lengths)
}

func (p *part) indexFrames(layout qvp.Layout, lengths []int32) error {
	p.flushOutput = layout.Flush
	p.shortGroups = layout.ShortGroups
	p.kind = layout.Kind
	if (p.kind == qvp.Dynamic || p.kind == qvp.Structure) && (layout.SchemaRevision == 0 || p.store == nil || layout.SchemaRevision > p.store.schemaRevision.Load()) {
		return fmt.Errorf("tsdbv2: unknown schema revision %d in extent %s", layout.SchemaRevision, p.path)
	}
	if p.store != nil && p.kind != p.store.kind {
		return fmt.Errorf("tsdbv2: extent %s has kind %d, table expects %d", p.path, p.kind, p.store.kind)
	}
	if len(lengths) != int(layout.Frames) {
		return errCorrupt
	}
	if err := p.dir.ValidateFrames(len(lengths)); err != nil {
		return err
	}
	p.foff = make([]int64, len(lengths))
	off := int64(qvp.HeaderSize)
	for i, length := range lengths {
		if length < 0 || off > layout.DirOff-qvp.FrameHeaderSize-int64(length) {
			return errCorrupt
		}
		p.foff[i] = off
		off += qvp.FrameHeaderSize + int64(length)
	}
	var rows uint64
	for _, n := range p.dir.Rows {
		rows += uint64(n)
	}
	if rows != layout.Rows || off != layout.DirOff {
		return errCorrupt
	}
	p.dirOff, p.rows = layout.DirOff, layout.Rows
	p.minTs, p.maxTs = p.dir.TimeRange()
	return nil
}

func (p *part) remove() error {
	return p.store.archives.Retire(partRef{ID: p.id, Partition: p.pid})
}

func (p *part) release() {
	if p.refs.Add(-1) != 0 {
		return
	}
	if p.unlinked.Load() {
		p.remove()
	}
}
