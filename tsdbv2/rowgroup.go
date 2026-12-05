package tsdbv2

import (
	"encoding/binary"
	"slices"
)

// A row group holds up to 4096 rows sorted by (series, timestamp). Each
// series contributes one run. Identical timestamp vectors are stored once
// and shared, which is the common case for polled tags.
//
//	base varint | rows uvarint | runs uvarint | run-table len | vectors len
//	run table:  series delta, rows, vector offset, vector len, values offset, values len
//	vectors:    time blocks, first timestamp relative to base
//	values:     one float block per run

type vecRef struct {
	off, n int
	ts     []int64
}

type groupBuilder struct {
	runTab, vecs, vals []byte
	tsArena            []int64
	runs, rows         int
	sidLo, sidHi       uint32
	tsLo, tsHi, base   int64
	lastSid            uint32
	lastTs             []int64
	lastOff, lastLen   int
	vecIndex           map[uint64][]vecRef
}

func newGroupBuilder() groupBuilder {
	return groupBuilder{vecIndex: make(map[uint64][]vecRef)}
}

func (g *groupBuilder) reset() {
	g.runTab = g.runTab[:0]
	g.vecs = g.vecs[:0]
	g.vals = g.vals[:0]
	g.tsArena = g.tsArena[:0]
	g.runs, g.rows = 0, 0
	g.lastSid = 0
	g.lastTs = nil
	clear(g.vecIndex)
}

// rawLen is an upper bound of the group's encoded size.
func (g *groupBuilder) rawLen() int {
	return 48 + len(g.runTab) + len(g.vecs) + len(g.vals)
}

func hashInt64s(ts []int64) uint64 {
	h := uint64(0x9E3779B97F4A7C15)
	for _, t := range ts {
		h = (h ^ uint64(t)) * 0x100000001B3
	}
	return h
}

// stash copies a timestamp vector into the group's arena so that sharing
// checks never look at memory the caller reuses.
func (g *groupBuilder) stash(ts []int64) []int64 {
	off := len(g.tsArena)
	g.tsArena = append(g.tsArena, ts...)
	return g.tsArena[off:]
}

func (g *groupBuilder) addVector(ts []int64) (int, int) {
	// The usual case: the next series was polled at the same instants.
	if g.runs > 0 && len(g.lastTs) == len(ts) && slices.Equal(g.lastTs, ts) {
		return g.lastOff, g.lastLen
	}
	h := hashInt64s(ts)
	for _, r := range g.vecIndex[h] {
		if len(r.ts) == len(ts) && slices.Equal(r.ts, ts) {
			return r.off, r.n
		}
	}
	off := len(g.vecs)
	g.vecs = appendTimeBlock(g.vecs, ts, g.base)
	n := len(g.vecs) - off
	st := g.stash(ts)
	g.vecIndex[h] = append(g.vecIndex[h], vecRef{off, n, st})
	g.lastTs, g.lastOff, g.lastLen = st, off, n
	return off, n
}

// addRun appends one run. Series ids must arrive strictly increasing and
// timestamps must increase within the run.
func (g *groupBuilder) addRun(sid uint32, ts []int64, val []float64) {
	lastTs := ts[len(ts)-1]
	if g.runs == 0 {
		g.sidLo, g.sidHi = sid, sid
		g.tsLo, g.tsHi = ts[0], lastTs
		g.base = ts[0]
	} else {
		g.sidHi = sid
		if ts[0] < g.tsLo {
			g.tsLo = ts[0]
		}
		if lastTs > g.tsHi {
			g.tsHi = lastTs
		}
	}
	voff, vlen := g.addVector(ts)
	aoff := len(g.vals)
	g.vals = appendFloatBlock(g.vals, val)
	g.runTab = binary.AppendVarint(g.runTab, int64(sid)-int64(g.lastSid))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(len(ts)))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(voff))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(vlen))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(aoff))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(len(g.vals)-aoff))
	g.lastSid = sid
	g.runs++
	g.rows += len(ts)
}

// appendTo writes the finished group to *dst and returns its offset and
// length there. The builder is reset.
func (g *groupBuilder) appendTo(dst *[]byte) (off, n int) {
	off = len(*dst)
	*dst = binary.AppendVarint(*dst, g.base)
	*dst = binary.AppendUvarint(*dst, uint64(g.rows))
	*dst = binary.AppendUvarint(*dst, uint64(g.runs))
	*dst = binary.AppendUvarint(*dst, uint64(len(g.runTab)))
	*dst = binary.AppendUvarint(*dst, uint64(len(g.vecs)))
	*dst = append(*dst, g.runTab...)
	*dst = append(*dst, g.vecs...)
	*dst = append(*dst, g.vals...)
	g.reset()
	return off, len(*dst) - off
}

// runVisitor receives the runs of a row group. The slices it gets are
// reused, so it must copy what it wants to keep.
type runVisitor func(sid uint32, ts []int64, val []float64)

// decodeGroup walks a row group in (series, timestamp) order and calls
// visit for every run. With filter set only the runs of sid are visited.
func decodeGroup(raw []byte, filter bool, sid uint32, visit runVisitor, s *scratchRows) error {
	base, k := binary.Varint(raw)
	if k <= 0 {
		return errCorrupt
	}
	raw = raw[k:]
	var head [4]uint64
	for i := range head {
		v, n := binary.Uvarint(raw)
		if n <= 0 {
			return errCorrupt
		}
		head[i] = v
		raw = raw[n:]
	}
	rows, runs, tabLen, vecsLen := head[0], head[1], head[2], head[3]
	if runs == 0 || rows == 0 || rows > maxRows || tabLen > uint64(len(raw)) {
		return errCorrupt
	}
	tab := raw[:tabLen]
	rest := raw[tabLen:]
	if vecsLen > uint64(len(rest)) {
		return errCorrupt
	}
	vecs, vals := rest[:vecsLen], rest[vecsLen:]
	var cur uint32
	for i := uint64(0); i < runs; i++ {
		d, n := binary.Varint(tab)
		if n <= 0 {
			return errCorrupt
		}
		tab = tab[n:]
		var f [5]uint64
		for j := range f {
			v, m := binary.Uvarint(tab)
			if m <= 0 {
				return errCorrupt
			}
			tab = tab[m:]
			f[j] = v
		}
		cur = uint32(int64(cur) + d)
		if filter && cur > sid {
			return nil
		}
		nRows, voff, vlen, aoff, alen := f[0], f[1], f[2], f[3], f[4]
		if voff > uint64(len(vecs)) || vlen > uint64(len(vecs))-voff ||
			aoff > uint64(len(vals)) || alen > uint64(len(vals))-aoff || nRows == 0 || nRows > maxRows {
			return errCorrupt
		}
		if err := s.decodePartRun(base, int(nRows), vecs[voff:voff+vlen], vals[aoff:aoff+alen]); err != nil {
			return err
		}
		if !filter || cur == sid {
			visit(cur, s.ts, s.val)
		}
	}
	return nil
}

// decodePartRun reads the two column payloads bounded by a QVP2 run entry.
// The enclosing WAL frame has its own decoding path.
func (s *scratchRows) decodePartRun(base int64, rows int, times, values []byte) error {
	var rest []byte
	var err error
	s.ts, rest, err = decodeTimeBlock(times, base, s.ts[:0])
	if err != nil || len(rest) != 0 || len(s.ts) != rows {
		return errCorrupt
	}
	s.val, rest, err = decodeFloatBlock(values, rows, s.val[:0])
	if err != nil || len(rest) != 0 || len(s.val) != rows {
		return errCorrupt
	}
	return nil
}
