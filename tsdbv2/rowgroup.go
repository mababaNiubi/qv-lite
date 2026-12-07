package tsdbv2

import (
	"encoding/binary"
	"slices"
)

// A row group holds up to 4096 rows sorted by (series, timestamp). Each
// series contributes one run. Identical timestamp vectors are stored once
// and shared, which is the common case for polled tags.
//
//	base varint | 0 | rows uvarint | runs uvarint | run-table len | vectors len | values len
//	run table:  series delta, rows, vector offset, vector len, values len
//	vectors:    time blocks, first timestamp relative to base
//	values:     one dense QVC column of the table's kind per run

type vecRef struct {
	off, n int
	ts     []int64
}

type groupBuilder struct {
	valueEncoder       valueColumnEncoder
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
func (g *groupBuilder) addRun(sid uint32, ts []int64, val []float64) error {
	values, err := g.valueEncoder.append(g.vals, val)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

func (g *groupBuilder) addWords(sid uint32, ts []int64, words []uint64) error {
	values, err := g.valueEncoder.appendWords(g.vals, words)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

func (g *groupBuilder) finishRun(sid uint32, ts []int64, values []byte) {
	aoff := len(g.vals)
	g.vals = values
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
	g.runTab = binary.AppendVarint(g.runTab, int64(sid)-int64(g.lastSid))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(len(ts)))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(voff))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(vlen))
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
	*dst = append(*dst, 0) // earlier groups have a positive row count here and store explicit value offsets
	*dst = binary.AppendUvarint(*dst, uint64(g.rows))
	*dst = binary.AppendUvarint(*dst, uint64(g.runs))
	*dst = binary.AppendUvarint(*dst, uint64(len(g.runTab)))
	*dst = binary.AppendUvarint(*dst, uint64(len(g.vecs)))
	*dst = binary.AppendUvarint(*dst, uint64(len(g.vals)))
	*dst = append(*dst, g.runTab...)
	*dst = append(*dst, g.vecs...)
	*dst = append(*dst, g.vals...)
	g.reset()
	return off, len(*dst) - off
}
