package tsdbv2

import (
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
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
	if scalarKind(r.part.kind) != columncodec.Float64 {
		return errCorrupt
	}
	return r.visitWords(g, filter, sid, func(id uint32, t []int64, w []uint64) {
		r.buf.rows.val = floatValues(r.buf.rows.val, w)
		visit(id, t, r.buf.rows.val)
	})
}

func (r *partReader) visitWords(g groupRef, filter bool, sid uint32, visit wordVisitor) error {
	if r.part.kind == columncodec.String {
		return errCorrupt
	}
	return r.visitColumns(g, filter, sid, func(sid uint32, times []int64, c columncodec.Column) { visit(sid, times, c.Words) })
}

func (r *partReader) visitColumns(g groupRef, filter bool, sid uint32, visit columnVisitor) error {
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
	if err := decodeGroupColumns(r.raw[off:off+size], filter, sid, r.part.kind, visit, &r.buf.rows); err != nil {
		return fmt.Errorf("tsdbv2: part %s frame %d: %w", r.part.path, g.frame, err)
	}
	return nil
}

func (p *part) visitSeriesColumns(sid uint32, start, end int64, b *readBuf, visit columnVisitor) error {
	var local [8]groupRef
	r := newPartReader(p, b)
	for _, group := range p.hits(sid, start, end, local[:0]) {
		if err := r.visitColumns(group, true, sid, visit); err != nil {
			return err
		}
	}
	return nil
}

func (p *part) read(sid uint32, start, end int64, dst []Sample, b *readBuf) ([]Sample, error) {
	if scalarKind(p.kind) != columncodec.Float64 {
		return dst, errCorrupt
	}
	return readPartSamples(p, sid, start, end, dst, b, columnWords, partFloatSample)
}

func partFloatSample(t int64, w uint64) Sample        { return Sample{Tms: t, V: math.Float64frombits(w)} }
func partWordSample(t int64, w uint64) wordSample     { return wordSample{Tms: t, V: w} }
func partTextSample(t int64, value string) textSample { return textSample{Tms: t, V: value} }
func columnWords(c columncodec.Column) []uint64       { return c.Words }
func columnText(c columncodec.Column) []string        { return c.Text }

func (p *part) readWords(sid uint32, start, end int64, dst []wordSample, b *readBuf) ([]wordSample, error) {
	if p.kind == columncodec.String {
		return dst, errCorrupt
	}
	return readPartSamples(p, sid, start, end, dst, b, columnWords, partWordSample)
}

func (p *part) readText(sid uint32, start, end int64, dst []textSample, b *readBuf) ([]textSample, error) {
	if p.kind != columncodec.String {
		return dst, errCorrupt
	}
	return readPartSamples(p, sid, start, end, dst, b, columnText, partTextSample)
}

func readPartSamples[S, V any](p *part, sid uint32, start, end int64, dst []S, b *readBuf, values func(columncodec.Column) []V, sample func(int64, V) S) ([]S, error) {
	// For a fully covered single-series extent the index knows the exact
	// count. Bound speculative allocation even when reading a damaged file.
	if p.dir.singleSeries(sid) && start <= p.minTs && end >= p.maxTs {
		maxReserveRows := uint64((32 << 20) / 16)
		if p.kind == columncodec.String {
			maxReserveRows = (32 << 20) / 24
		}
		dst = slices.Grow(dst, int(min(p.rows, maxReserveRows)))
	}
	err := p.visitSeriesColumns(sid, start, end, b, func(_ uint32, ts []int64, c columncodec.Column) {
		val := values(c)
		for i, t := range ts {
			if t >= start && t <= end {
				dst = append(dst, sample(t, val[i]))
			}
		}
	})
	return dst, err
}

func (p *part) latest(sid uint32, cutoff int64, b *readBuf) (Sample, bool, error) {
	if scalarKind(p.kind) != columncodec.Float64 {
		return Sample{}, false, errCorrupt
	}
	best, found, err := p.latestWord(sid, cutoff, b)
	return partFloatSample(best.Tms, best.V), found, err
}

func (p *part) latestWord(sid uint32, cutoff int64, b *readBuf) (wordSample, bool, error) {
	if p.kind == columncodec.String {
		return wordSample{}, false, errCorrupt
	}
	return latestPartSample(p, sid, cutoff, b, columnWords, partWordSample)
}

func (p *part) latestText(sid uint32, cutoff int64, b *readBuf) (textSample, bool, error) {
	if p.kind != columncodec.String {
		return textSample{}, false, errCorrupt
	}
	return latestPartSample(p, sid, cutoff, b, columnText, partTextSample)
}

func latestPartSample[S, V any](p *part, sid uint32, cutoff int64, b *readBuf, values func(columncodec.Column) []V, sample func(int64, V) S) (S, bool, error) {
	var zero S
	d := &p.dir
	end := sort.Search(d.n, func(i int) bool { return d.sidLo[i] > sid })
	reader := newPartReader(p, b)
	for i := end - 1; i >= 0 && d.sidHi[i] >= sid; i-- {
		if d.tsHi[i] < cutoff {
			continue
		}
		var best S
		found := false
		err := reader.visitColumns(d.group(i), true, sid, func(_ uint32, ts []int64, c columncodec.Column) {
			last := len(ts) - 1
			if ts[last] >= cutoff {
				best, found = sample(ts[last], values(c)[last]), true
			}
		})
		if err != nil || found {
			return best, found, err
		}
	}
	return zero, false, nil
}
