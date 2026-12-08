package qvp

import (
	"encoding/binary"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// 行组按序列 ID 和时间戳排列，每条序列对应一个连续的 run。
// 时间轴完全相同的 run 共用一份时间向量。出现漏点或抖动后，
// 该时间向量单独编码，读者仍按各自偏移定位。
//
//	base varint | 0 | rows uvarint | runs uvarint | run-table len | vectors len | values len
//	run table:  series delta, rows, vector offset, vector len, values len
//	vectors:    time blocks, first timestamp relative to base
//	values:     one dense QVC column of the table's kind per run

type vecRef struct {
	off, n int
	TS     []int64
}

type Group struct {
	valueEncoder       columnEncoder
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

func NewGroup() Group {
	return Group{vecIndex: make(map[uint64][]vecRef)}
}

func (g *Group) reset() {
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
func (g *Group) RawLen() int {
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
func (g *Group) stash(ts []int64) []int64 {
	off := len(g.tsArena)
	g.tsArena = append(g.tsArena, ts...)
	return g.tsArena[off:]
}

func (g *Group) addVector(ts []int64) (int, int) {
	// The usual case: the next series was polled at the same instants.
	if g.runs > 0 && len(g.lastTs) == len(ts) && slices.Equal(g.lastTs, ts) {
		return g.lastOff, g.lastLen
	}
	h := hashInt64s(ts)
	for _, r := range g.vecIndex[h] {
		if len(r.TS) == len(ts) && slices.Equal(r.TS, ts) {
			return r.off, r.n
		}
	}
	off := len(g.vecs)
	g.vecs = disk.AppendTimeBlock(g.vecs, ts, g.base)
	n := len(g.vecs) - off
	st := g.stash(ts)
	g.vecIndex[h] = append(g.vecIndex[h], vecRef{off, n, st})
	g.lastTs, g.lastOff, g.lastLen = st, off, n
	return off, n
}

// addRun appends one run. Series ids must arrive strictly increasing and
// timestamps must increase within the run.
func (g *Group) AddFloats(sid uint32, ts []int64, val []float64) error {
	values, err := g.valueEncoder.append(g.vals, val)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

func (g *Group) AddWords(sid uint32, ts []int64, words []uint64) error {
	values, err := g.valueEncoder.appendWords(g.vals, words)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

func (g *Group) finishRun(sid uint32, ts []int64, values []byte) {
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
func (g *Group) AppendTo(dst *[]byte) (off, n int) {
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

// SetEncoding 固定此数据区正文使用的值列类型和保真选项。
func (g *Group) SetEncoding(kind columncodec.Kind, opts columncodec.Options) {
	g.valueEncoder.kind = ScalarKind(kind)
	g.valueEncoder.options = columncodec.Options{}
	if g.valueEncoder.kind == columncodec.Float64 {
		g.valueEncoder.options = opts
	}
}

func (g *Group) Rows() int { return g.rows }
func (g *Group) Runs() int { return g.runs }

func (g *Group) Bounds() (uint32, uint32, int64, int64) {
	return g.sidLo, g.sidHi, g.tsLo, g.tsHi
}

// AddText 写入一个文本或结构列。方法返回后调用方可以复用输入切片。
func (g *Group) AddText(sid uint32, ts []int64, values []string, room int) error {
	var encoded []byte
	var err error
	if g.valueEncoder.kind == columncodec.String {
		encoded, err = g.valueEncoder.encoder.Append(g.vals, columncodec.Column{Kind: columncodec.String, Text: values}, g.valueEncoder.options)
	} else {
		encoded, err = g.valueEncoder.appendCompound(g.vals, values, room)
	}
	if err == nil {
		g.finishRun(sid, ts, encoded)
	}
	return err
}
