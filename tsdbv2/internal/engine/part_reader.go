package engine

import (
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

type groupRef struct{ frame, off, rawLen, index int32 }

// hits 根据稀疏行组目录找出可能包含 sid 在 [start, end] 内行的行组列表。
// 若整个 part 只含这一条序列（SingleSeries），行组时间区间严格不重叠且递增，直接二分 TsLo/TsHi；
// 否则按 SidHi >= sid 二分定位起点，扫到 SidLo > sid 即停，逐个核对时间交集。
func (p *part) hits(sid uint32, start, end int64, dst []groupRef) []groupRef {
	groups, _ := p.hitsWithRows(sid, start, end, dst)
	return groups
}

// Count only fully covered single-SID groups. Mixed groups and partial
// windows contribute no speculative result capacity.
func (p *part) hitsWithRows(sid uint32, start, end int64, dst []groupRef) ([]groupRef, uint64) {
	var rows uint64
	d := &p.dir
	first, last := 0, d.N
	if d.SingleSeries(sid) {
		if start > p.minTs {
			first = sort.Search(last, func(i int) bool { return d.TsHi[i] >= start })
		}
		if end < p.maxTs {
			last = sort.Search(last, func(i int) bool { return d.TsLo[i] > end })
		}
	} else {
		first = sort.Search(last, func(i int) bool { return d.SidHi[i] >= sid })
	}
	for i := first; i < last && d.SidLo[i] <= sid; i++ {
		if d.TsHi[i] >= start && d.TsLo[i] <= end {
			dst = append(dst, groupAt(d, i))
			if d.SidLo[i] == sid && d.SidHi[i] == sid && start <= d.TsLo[i] && end >= d.TsHi[i] {
				rows += uint64(d.Rows[i])
			}
		}
	}
	return dst, rows
}

func groupAt(d *qvp.Directory, i int) groupRef {
	return groupRef{index: int32(i), frame: d.Frame[i], off: d.Off[i], rawLen: d.RawLen[i]}
}

// partReader 在读取同一 part 的相邻行组时复用同一帧解压缓冲；
// 底层 readBuf 归单次查询或单个合并游标独占。
type partReader struct {
	part   *part
	buf    *readBuf
	frame  int32
	raw    []byte
	rawGen uint64 // 0 表示持有不可变缓存载荷
}

func newPartReader(p *part, b *readBuf) partReader {
	return partReader{part: p, buf: b, frame: -1}
}

func (r *partReader) visitGroup(g groupRef, filter bool, sid uint32, visit qvp.FloatVisitor) error {
	if r.part.kind != columncodec.Float64 {
		return errCorrupt
	}
	return r.visitWords(g, filter, sid, func(id uint32, t []int64, w []uint64) {
		visit(id, t, r.buf.rows.Floats(w))
	})
}

func (r *partReader) visitWords(g groupRef, filter bool, sid uint32, visit qvp.WordVisitor) error {
	if qvp.VariablePayload(r.part.kind) {
		return errCorrupt
	}
	return r.visitColumns(g, filter, sid, func(sid uint32, times []int64, c columncodec.Column) { visit(sid, times, c.Words) })
}

func (r *partReader) groupData(g groupRef) ([]byte, error) {
	// 同一帧的相邻组之间，其他 Part 的游标也可能借用过这份工作区。
	if r.frame != g.frame || r.raw == nil || (r.rawGen != 0 && r.rawGen != r.buf.rawGen) {
		before := r.buf.rawGen
		raw, err := r.part.frame(int(g.frame), r.buf)
		if err != nil {
			return nil, r.groupError(g, err)
		}
		r.raw, r.frame = raw, g.frame
		r.rawGen = 0
		if r.buf.rawGen != before {
			r.rawGen = r.buf.rawGen
		}
	}
	off, size := int(g.off), int(g.rawLen)
	if off < 0 || size <= 0 || off > len(r.raw) || size > len(r.raw)-off {
		return nil, fmt.Errorf("tsdbv2: part %s frame %d group offset %d length %d: %w", r.part.path, g.frame, off, size, errCorrupt)
	}
	data := r.raw[off : off+size]
	if qvp.IsShort(data) {
		d, i := &r.part.dir, int(g.index)
		if !r.part.shortGroups || i < 0 || i >= d.N || !qvp.ShortMatches(data, d.SidLo[i], d.SidHi[i], d.Rows[i]) {
			return nil, errCorrupt
		}
	}
	return data, nil
}

func (r *partReader) groupError(g groupRef, err error) error {
	return fmt.Errorf("tsdbv2: part %s frame %d: %w", r.part.path, g.frame, err)
}

func (r *partReader) visitColumns(g groupRef, filter bool, sid uint32, visit qvp.ColumnVisitor) error {
	raw, err := r.groupData(g)
	if err != nil {
		return err
	}
	if err := qvp.DecodeColumns(raw, filter, sid, r.part.kind, visit, &r.buf.rows); err != nil {
		return r.groupError(g, err)
	}
	return nil
}

// All matched runs remain validated, including the payload outside the window.
func (r *partReader) visitRange(g groupRef, sid uint32, start, end int64, lastOnly bool, visit qvp.ColumnVisitor) error {
	raw, err := r.groupData(g)
	if err != nil {
		return err
	}
	if err := qvp.DecodeRange(raw, sid, r.part.kind, start, end, lastOnly, visit, &r.buf.rows); err != nil {
		return r.groupError(g, err)
	}
	return nil
}

func (p *part) read(sid uint32, start, end int64, dst []Sample, b *readBuf) ([]Sample, error) {
	if p.kind != columncodec.Float64 {
		return dst, errCorrupt
	}
	return readPartSamples(p, sid, start, end, dst, b, columnWords, partFloatSample)
}

func partFloatSample(t int64, w uint64) Sample              { return Sample{Tms: t, V: math.Float64frombits(w)} }
func partWordSample(t int64, w uint64) wordSample           { return wordSample{Tms: t, V: w} }
func partPayloadSample(t int64, value string) payloadSample { return payloadSample{Tms: t, V: value} }
func columnWords(c columncodec.Column) []uint64             { return c.Words }
func columnText(c columncodec.Column) []string              { return c.Text }

func (p *part) readWords(sid uint32, start, end int64, dst []wordSample, b *readBuf) ([]wordSample, error) {
	if qvp.VariablePayload(p.kind) {
		return dst, errCorrupt
	}
	return readPartSamples(p, sid, start, end, dst, b, columnWords, partWordSample)
}

func (p *part) readText(sid uint32, start, end int64, dst []payloadSample, b *readBuf) ([]payloadSample, error) {
	if !qvp.VariablePayload(p.kind) {
		return dst, errCorrupt
	}
	return readPartSamples(p, sid, start, end, dst, b, columnText, partPayloadSample)
}

func readPartSamples[S, V any](p *part, sid uint32, start, end int64, dst []S, b *readBuf, values func(columncodec.Column) []V, sample func(int64, V) S) ([]S, error) {
	var local [8]groupRef
	groups, rows := p.hitsWithRows(sid, start, end, local[:0])
	// Keep the existing 32 MiB cap on directory-based preallocation.
	if rows > 0 {
		maxReserveRows := uint64((32 << 20) / 16)
		if qvp.VariablePayload(p.kind) {
			maxReserveRows = (32 << 20) / 24
		}
		dst = slices.Grow(dst, int(min(rows, maxReserveRows)))
	}
	reader := newPartReader(p, b)
	visit := func(_ uint32, ts []int64, c columncodec.Column) {
		val := values(c)
		dst = slices.Grow(dst, len(ts))
		for i, t := range ts {
			dst = append(dst, sample(t, val[i]))
		}
	}
	for _, g := range groups {
		if err := reader.visitRange(g, sid, start, end, false, visit); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (p *part) latest(sid uint32, cutoff int64, b *readBuf) (Sample, bool, error) {
	if p.kind != columncodec.Float64 {
		return Sample{}, false, errCorrupt
	}
	best, found, err := p.latestWord(sid, cutoff, b)
	return partFloatSample(best.Tms, best.V), found, err
}

func (p *part) latestWord(sid uint32, cutoff int64, b *readBuf) (wordSample, bool, error) {
	if qvp.VariablePayload(p.kind) {
		return wordSample{}, false, errCorrupt
	}
	return latestPartSample(p, sid, cutoff, b, columnWords, partWordSample)
}

func (p *part) latestText(sid uint32, cutoff int64, b *readBuf) (payloadSample, bool, error) {
	if !qvp.VariablePayload(p.kind) {
		return payloadSample{}, false, errCorrupt
	}
	return latestPartSample(p, sid, cutoff, b, columnText, partPayloadSample)
}

func latestPartSample[S, V any](p *part, sid uint32, cutoff int64, b *readBuf, values func(columncodec.Column) []V, sample func(int64, V) S) (S, bool, error) {
	var zero S
	d := &p.dir
	end := sort.Search(d.N, func(i int) bool { return d.SidLo[i] > sid })
	reader := newPartReader(p, b)
	for i := end - 1; i >= 0 && d.SidHi[i] >= sid; i-- {
		if d.TsHi[i] < cutoff {
			continue
		}
		var best S
		found := false
		err := reader.visitRange(groupAt(d, i), sid, cutoff, math.MaxInt64, true, func(_ uint32, ts []int64, c columncodec.Column) {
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
