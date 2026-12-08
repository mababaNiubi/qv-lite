package engine

import (
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine/archive"
)

// part 是一段带索引的 QVP2 正文。快照持有它直到查询完成，
// 读取偏移从正文起算，真实文件位置由归档包约束。
type part struct {
	kind         columncodec.Kind
	path         string
	id, pid      uint64
	f            io.ReaderAt
	size         int64
	loose        *os.File
	store        *partStore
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
	if span, ok := s.archives.Lookup(ref); ok {
		return s.openSpan(ref, span)
	}
	// Standalone QVP2 extents written by an earlier V2 checkout have
	// the same body. A normal merge packs them into a new generation.
	path := s.loosePath(ref)
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, s.archives.Missing(ref, err)
	}
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	p := &part{path: path, id: ref.ID, pid: ref.Partition, f: f, loose: f, size: st.Size(), dec: s.decoder, store: s}
	if err := p.loadIndex(); err != nil {
		f.Close()
		return nil, err
	}
	return p, nil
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
	layout, err := readPartLayout(p.f, p.size, p.path, partRef{ID: p.id, Partition: p.pid})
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
	if layout.dirRawLen > 0 {
		data, err = p.dec.DecodeAll(data, nil)
		if err != nil || len(data) != int(layout.dirRawLen) {
			return errCorrupt
		}
	}
	lengths, err := decodeDirectory(data, &p.dir)
	if err != nil {
		return err
	}
	return p.indexFrames(layout, lengths)
}

func (p *part) indexFrames(layout partLayout, lengths []int32) error {
	p.kind = scalarKind(layout.kind)
	if (p.kind == compoundDynamic || p.kind == compoundStructure) && (layout.schemaRevision == 0 || p.store == nil || layout.schemaRevision > p.store.schemaRevision.Load()) {
		return fmt.Errorf("tsdbv2: unknown schema revision %d in extent %s", layout.schemaRevision, p.path)
	}
	if p.store != nil && p.kind != scalarKind(p.store.kind) {
		return fmt.Errorf("tsdbv2: extent %s has kind %d, table expects %d", p.path, p.kind, scalarKind(p.store.kind))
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
	var rows uint64
	for _, n := range p.dir.rows {
		rows += uint64(n)
	}
	if rows != layout.rows || off != layout.dirOff {
		return errCorrupt
	}
	p.dirOff, p.rows = layout.dirOff, layout.rows
	p.minTs, p.maxTs = p.dir.timeRange()
	return nil
}

func (p *part) close() error {
	if p.loose != nil {
		err := p.loose.Close()
		p.loose = nil
		return err
	}
	return nil
}

func (p *part) remove() error {
	if p.loose == nil {
		return p.store.archives.Retire(partRef{ID: p.id, Partition: p.pid})
	}
	if err := p.close(); err != nil {
		return err
	}
	if err := os.Remove(p.path); err != nil {
		return err
	}
	p.store.removeEmptyPartition(p.pid)
	return nil
}

func (p *part) release() {
	if p.refs.Add(-1) != 0 {
		return
	}
	if p.unlinked.Load() {
		p.remove()
	} else {
		p.close()
	}
}
