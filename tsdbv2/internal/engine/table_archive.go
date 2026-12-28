package engine

import (
	"errors"
	"io"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// Only the merge worker relocates files, after normal merges have drained.
// Copy the surviving spans to independent generations. A new ID makes both
// outcomes of an ambiguous MANIFEST sync unambiguous on discovery.
func (tbl *Table) reclaimArchive(pid uint64) (bool, error) {
	path, credit := tbl.parts.archives.TakeSparse(pid)
	if path == "" {
		return false, nil
	}
	snap := tbl.acquire()
	var inputs []*part
	for _, p := range snap.parts {
		if p.pid == pid && p.path == path {
			p.refs.Add(1)
			inputs = append(inputs, p)
			credit -= p.size + archiveHeaderSize
		}
	}
	tbl.release(snap)
	defer func() {
		for _, p := range inputs {
			p.release()
		}
	}()
	if len(inputs) == 0 || credit < 0 {
		return true, nil
	}

	replacements := make(map[*part]*part, len(inputs))
	// Once MANIFEST append begins, recovery exclusively owns cleanup.
	attempted := false
	defer func() {
		if !attempted {
			for _, p := range replacements {
				_ = p.remove()
			}
		}
	}()
	rec := &manRecord{}
	buf := make([]byte, 128<<10)
	for _, p := range inputs {
		out, err := tbl.copyArchivePart(p, buf)
		if err != nil {
			if errors.Is(err, errMergeCanceled) {
				return false, err
			}
			// Optional maintenance must not poison a healthy table on ENOSPC.
			tbl.addStat(func(s *Stats) { s.ArchiveCopyErrors++ })
			return true, nil
		}
		replacements[p] = out
		rec.removes = append(rec.removes, partRef{ID: p.id, Partition: pid})
		rec.adds = append(rec.adds, partEntry{Ref: partRef{ID: out.id, Partition: pid}, Seq: p.seq})
	}
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	if tbl.merge.cancel.Load() || tbl.err() != nil {
		return false, errMergeCanceled
	}
	found := 0
	for _, p := range tbl.view.current.Load().parts {
		if replacements[p] != nil {
			found++
		}
	}
	if found != len(inputs) {
		return true, nil
	} // concurrent partition expiration
	rec.watermark = tbl.man.currentWatermark()
	attempted = true
	err := tbl.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		parts := append([]*part(nil), s.parts...)
		for i, p := range parts {
			if next := replacements[p]; next != nil {
				p.unlinked.Store(true)
				parts[i] = next
			}
		}
		s.parts = parts
	})
	if err != nil {
		return false, err
	}
	tbl.addStat(func(s *Stats) { s.ArchiveReclaims++ })
	return true, nil
}

func (tbl *Table) copyArchivePart(p *part, buf []byte) (*part, error) {
	ref := partRef{ID: tbl.parts.nextID.Add(1) - 1, Partition: p.pid}
	w := tbl.parts.archives.NewDirectWriter(ref)
	defer w.Close()
	for off := int64(0); off < p.size; {
		if tbl.merge.cancel.Load() {
			return nil, errMergeCanceled
		}
		chunk := buf[:min(int64(len(buf)), p.size-off)]
		if n, err := p.f.ReadAt(chunk, off); err != nil {
			return nil, err
		} else if n != len(chunk) {
			return nil, io.ErrUnexpectedEOF
		}
		if off == 0 {
			if err := qvp.RelocateHeader(chunk[:qvp.HeaderSize], partRef{ID: p.id, Partition: p.pid}, ref.ID); err != nil {
				return nil, err
			}
		}
		if n, err := w.Write(chunk); err != nil {
			return nil, err
		} else if n != len(chunk) {
			return nil, io.ErrShortWrite
		}
		off += int64(len(chunk))
	}
	span, err := w.Commit(true, false)
	if err != nil {
		return nil, err
	}
	tbl.addStat(func(s *Stats) { s.ArchiveCopyBytes += p.size + archiveHeaderSize })
	out, err := tbl.parts.openSpan(ref, span)
	if err != nil {
		_ = tbl.parts.archives.Retire(ref)
		return nil, err
	}
	out.seq = p.seq
	return out, nil
}
