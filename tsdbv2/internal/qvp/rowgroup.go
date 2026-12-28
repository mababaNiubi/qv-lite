package qvp

import (
	"encoding/binary"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// 普通行组布局（按 sid 升序排列，每条序列对应一个连续 run；时间轴相同的 run 共享同一份时间向量）：
//
//	base varint | rows uvarint | runs uvarint | run表长 | 时间区长 | 值区长
//	run 表：每条 run 依次存 sid差(varint)、行数、时间偏移、时间长、值列长（连续值列，累加长度定位）
//	时间区：TimeBlock 列表，首时间戳相对于 base
//	值区：  按 run 顺序紧挨存放的稠密 QVC 列（或 QCX1 复合列）

type vecRef struct {
	off, n int
	TS     []int64
}

type Group struct {
	batch              shortBatch
	valueEncoder       columnEncoder
	runTab, vecs, vals []byte
	tsArena            []int64
	runs, rows         int
	sidLo, sidHi       uint32
	tsLo, tsHi, base   int64
	lastSid            uint32
	lastEnd            int64
	lastTs             []int64
	lastOff, lastLen   int
	vecIndex           map[uint64][]vecRef
}

// NewGroup 在写入第一行之前固定类型。十进制提示只用于浮点。
func NewGroup(kind columncodec.Kind, opts columncodec.Options) Group {
	if kind != columncodec.Float64 {
		opts = columncodec.Options{}
	}
	return Group{valueEncoder: columnEncoder{kind: kind, options: opts}, vecIndex: make(map[uint64][]vecRef)}
}

func (g *Group) reset() {
	g.batch.times = g.batch.times[:0]
	g.batch.words = g.batch.words[:0]
	g.runTab = g.runTab[:0]
	g.vecs = g.vecs[:0]
	g.vals = g.vals[:0]
	g.tsArena = g.tsArena[:0]
	g.runs, g.rows = 0, 0
	g.lastSid = 0
	g.lastTs = nil
	clear(g.vecIndex)
}

// RawLen 返回当前行组编码后的保守上界长度。
func (g *Group) RawLen() int {
	if g.Short() {
		return shortHeader + 16*g.rows
	}
	return 48 + len(g.runTab) + len(g.vecs) + len(g.vals)
}

func hashInt64s(ts []int64) uint64 {
	h := uint64(0x9E3779B97F4A7C15)
	for _, t := range ts {
		h = (h ^ uint64(t)) * 0x100000001B3
	}
	return h
}

// stash 把时间戳向量复制进组内 arena，避免去重比对引用到调用方会被复用的切片。
func (g *Group) stash(ts []int64) []int64 {
	off := len(g.tsArena)
	g.tsArena = append(g.tsArena, ts...)
	return g.tsArena[off:]
}

func (g *Group) addVector(ts []int64) (int, int) {
	// 常见情况：相邻两条序列在同一批轮询时刻采样，直接复用上一份时间向量。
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

func (g *Group) validRun(sid uint32, ts []int64, n int) bool {
	if n <= 0 || n != len(ts) || n > MergeGroupRows || g.runs > 0 && (sid < g.lastSid || sid == g.lastSid && ts[0] <= g.lastEnd) {
		return false
	}
	return disk.StrictTimes(ts)
}

// AddFloats 追加一条序列 run（按 SID、时间戳严格递增）。
func (g *Group) AddFloats(sid uint32, ts []int64, val []float64) error {
	if err := g.expandShort(); err != nil {
		return err
	}

	if !g.validRun(sid, ts, len(val)) {
		return columncodec.ErrColumn
	}
	values, err := g.valueEncoder.append(g.vals, val)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

func (g *Group) AddWords(sid uint32, ts []int64, words []uint64) error {
	if err := g.expandShort(); err != nil {
		return err
	}

	if !g.validRun(sid, ts, len(words)) {
		return columncodec.ErrColumn
	}
	values, err := g.valueEncoder.appendWords(g.vals, words)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

// AddFrameTicks 直接将同精度整数刻度编码为 QVC 列（跳过浮点往返校验）。
func (g *Group) AddFrameTicks(sid uint32, ts []int64, ticks []uint64) error {
	if err := g.expandShort(); err != nil {
		return err
	}

	if !g.validRun(sid, ts, len(ticks)) {
		return columncodec.ErrColumn
	}
	values, err := g.valueEncoder.appendFrameTicks(g.vals, ticks)
	if err != nil {
		return err
	}
	g.finishRun(sid, ts, values)
	return nil
}

// AddRawValues 原样追加已校验过的稠密 QVC 值列字节（跳过解码与重编码）。
func (g *Group) AddRawValues(sid uint32, ts []int64, values []byte) error {
	if err := g.expandShort(); err != nil {
		return err
	}

	if !g.validRun(sid, ts, len(ts)) || len(values) == 0 {
		return columncodec.ErrColumn
	}
	g.finishRun(sid, ts, append(g.vals, values...))
	return nil
}

func (g *Group) finishRun(sid uint32, ts []int64, values []byte) {
	aoff := len(g.vals)
	g.vals = values
	g.noteBounds(sid, ts)
	lastTs := ts[len(ts)-1]
	voff, vlen := g.addVector(ts)
	g.runTab = binary.AppendVarint(g.runTab, int64(sid)-int64(g.lastSid))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(len(ts)))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(voff))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(vlen))
	g.runTab = binary.AppendUvarint(g.runTab, uint64(len(g.vals)-aoff))
	g.lastSid, g.lastEnd = sid, lastTs
	g.runs++
	g.rows += len(ts)
}

// AppendTo 将当前行组写出到 *dst，返回起始偏移与写入长度，并重置构建器供下一组复用。
func (g *Group) AppendTo(dst *[]byte) (off, n int) {
	off = len(*dst)
	if g.Short() {
		*dst = g.appendShort(*dst)
		g.reset()
		return off, len(*dst) - off
	}
	*dst = binary.AppendVarint(*dst, g.base)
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

func (g *Group) Rows() int { return g.rows }
func (g *Group) Runs() int { return g.runs }

// EdgeTimes returns the first and last keys' timestamps in SID order.
// Group min/max cannot identify overlap when a group contains multiple SIDs.
func (g *Group) EdgeTimes() (int64, int64) { return g.base, g.lastEnd }

func (g *Group) Bounds() (uint32, uint32, int64, int64) {
	return g.sidLo, g.sidHi, g.tsLo, g.tsHi
}

// AddText 写入一个文本或结构列。方法返回后调用方可以复用输入切片。
func (g *Group) AddText(sid uint32, ts []int64, values []string, room int) error {
	if err := g.expandShort(); err != nil {
		return err
	}

	if !g.validRun(sid, ts, len(values)) {
		return columncodec.ErrColumn
	}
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

func (g *Group) noteBounds(sid uint32, ts []int64) {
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
}
