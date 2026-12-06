package tsdbv2

import (
	"fmt"
	"slices"
	"sort"
)

type groupRef struct{ frame, off, rawLen int32 }

// hits returns the row groups that may hold rows of sid in [start, end].
func (p *part) hits(sid uint32, start, end int64, dst []groupRef) []groupRef {
	d := &p.dir
	first, last := 0, d.n
	if d.singleSeries(sid) {
		if start > p.minTs {
			first = sort.Search(last, func(i int) bool { return d.tsHi[i] >= start })
		}
		if end < p.maxTs {
			last = sort.Search(last, func(i int) bool { return d.tsLo[i] > end })
		}
	} else {
		first = sort.Search(last, func(i int) bool { return d.sidHi[i] >= sid })
	}
	for i := first; i < last && d.sidLo[i] <= sid; i++ {
		if d.tsHi[i] >= start && d.tsLo[i] <= end {
			dst = append(dst, d.group(i))
		}
	}
	return dst
}

func (d *partDir) group(i int) groupRef {
	return groupRef{frame: d.frame[i], off: d.off[i], rawLen: d.rawLen[i]}
}

// A partReader retains one decoded frame across adjacent groups. Its buffer
// belongs to one query or one merge cursor.
type partReader struct {
	part  *part
	buf   *readBuf
	frame int32
	raw   []byte
}

func newPartReader(p *part, b *readBuf) partReader {
	return partReader{part: p, buf: b, frame: -1}
}

func (r *partReader) visitGroup(g groupRef, filter bool, sid uint32, visit runVisitor) error {
	if r.frame != g.frame || r.raw == nil {
		raw, err := r.part.frame(int(g.frame), r.buf)
		if err != nil {
			return fmt.Errorf("tsdbv2: part %s frame %d: %w", r.part.path, g.frame, err)
		}
		r.raw, r.frame = raw, g.frame
	}
	off, size := int(g.off), int(g.rawLen)
	if off < 0 || size <= 0 || off > len(r.raw) || size > len(r.raw)-off {
		return fmt.Errorf("tsdbv2: part %s frame %d group offset %d length %d: %w", r.part.path, g.frame, off, size, errCorrupt)
	}
	if err := decodeGroup(r.raw[off:off+size], filter, sid, visit, &r.buf.rows); err != nil {
		return fmt.Errorf("tsdbv2: part %s frame %d: %w", r.part.path, g.frame, err)
	}
	return nil
}

func (p *part) visitSeries(sid uint32, start, end int64, b *readBuf, visit runVisitor) error {
	var local [8]groupRef
	r := newPartReader(p, b)
	for _, group := range p.hits(sid, start, end, local[:0]) {
		if err := r.visitGroup(group, true, sid, visit); err != nil {
			return err
		}
	}
	return nil
}

func (p *part) read(sid uint32, start, end int64, dst []Sample, b *readBuf) ([]Sample, error) {
	// For a fully covered single-series extent the index knows the exact
	// count. Bound speculative allocation even when reading a damaged file.
	if p.dir.singleSeries(sid) && start <= p.minTs && end >= p.maxTs {
		const maxReserveRows = (32 << 20) / 16
		dst = slices.Grow(dst, int(min(p.rows, maxReserveRows)))
	}
	err := p.visitSeries(sid, start, end, b, func(_ uint32, ts []int64, val []float64) {
		for i, t := range ts {
			if t >= start && t <= end {
				dst = append(dst, Sample{Tms: t, V: val[i]})
			}
		}
	})
	return dst, err
}

func (p *part) latest(sid uint32, cutoff int64, b *readBuf) (Sample, bool, error) {
	d := &p.dir
	end := sort.Search(d.n, func(i int) bool { return d.sidLo[i] > sid })
	reader := newPartReader(p, b)
	for i := end - 1; i >= 0 && d.sidHi[i] >= sid; i-- {
		if d.tsHi[i] < cutoff {
			continue
		}
		var best Sample
		found := false
		err := reader.visitGroup(d.group(i), true, sid, func(_ uint32, ts []int64, val []float64) {
			last := len(ts) - 1
			if ts[last] >= cutoff {
				best, found = Sample{Tms: ts[last], V: val[last]}, true
			}
		})
		if err != nil || found {
			return best, found, err
		}
	}
	return Sample{}, false, nil
}
