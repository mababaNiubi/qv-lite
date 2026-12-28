package engine

import (
	"cmp"
	"container/heap"
	"math"
	"slices"
	"sync/atomic"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

const (
	// 合并游标顺序预读缓冲上限：总新增硬封顶 4 MiB，单游标 16 KiB..128 KiB。
	mergeReadBufMaxTotal = 4 << 20
	mergeReadBufMaxEach  = 128 << 10
	mergeReadBufMinEach  = 16 << 10
	// 严格无重叠合并中，行数 >= 该阈值的定长 run 直接原样搬运已编码的 QVC 字节。
	mergeRawPassMinRows = 256
)

func newMergeCursor(p *part, perCursor, rawMinRows int, useTicks bool, places uint8) (*partCursor, error) {
	buf := new(readBuf)
	if dataBytes := p.dirOff - qvp.HeaderSize; perCursor >= mergeReadBufMinEach && dataBytes > 0 {
		buf.seq = newSeqReader(p.f, p.dirOff, int(min(int64(perCursor), dataBytes)))
	}
	c := &partCursor{
		reader:     newPartReader(p, buf),
		rawMinRows: rawMinRows,
		useTicks:   useTicks,
		places:     places,
	}
	if err := c.load(); err != nil {
		return nil, err
	}
	return c, nil
}

// cursorHeap 实现多路流式合并：按 (sid 升序, 当前时间戳升序, seq 降序, part.id 降序) 排成小顶堆，
// 因此同时间戳下堆顶永远是较新提交的那个 part。
// 每个游标只持有当前解码的行组，避免把稠密长序列整条载入内存。
type cursorHeap []*partCursor

func (h cursorHeap) Len() int      { return len(h) }
func (h cursorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h cursorHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.sid() != b.sid() {
		return a.sid() < b.sid()
	}
	at, bt := a.TS[a.runs[a.cur].tsOff+a.pos], b.TS[b.runs[b.cur].tsOff+b.pos]
	if at != bt {
		return at < bt
	}
	if a.reader.part.seq != b.reader.part.seq {
		return a.reader.part.seq > b.reader.part.seq
	}
	return a.reader.part.id > b.reader.part.id
}
func (h *cursorHeap) Push(x any) { *h = append(*h, x.(*partCursor)) }
func (h *cursorHeap) Pop() any {
	a := *h
	n := len(a) - 1
	c := a[n]
	a[n] = nil
	*h = a[:n]
	return c
}

// prefix 计算当前堆顶 run 可一次整段消费的长度：
// 无重叠时直接吐完整个 run；发生重叠时消费到严格早于次小游标首时间戳为止（同时间戳每次只吐 1 行以便去重）。
func (h cursorHeap) prefix(ts []int64) int {
	if len(h) == 1 {
		return len(ts)
	}
	next := 1
	if len(h) > 2 && h.Less(2, 1) {
		next = 2
	}
	if h[next].sid() != h[0].sid() {
		return len(ts)
	}
	other, _ := h[next].rows()
	if ts[len(ts)-1] < other[0] {
		return len(ts)
	}
	n, _ := slices.BinarySearch(ts, other[0])
	return max(1, n)
}

func siftDownUint64(h []uint64, i int) {
	n := len(h)
	for {
		left := 2*i + 1
		if left >= n {
			return
		}
		smallest := left
		if right := left + 1; right < n && h[right] < h[left] {
			smallest = right
		}
		if h[i] <= h[smallest] {
			return
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

func emitCursorRun(out *mergeOutput, c *partCursor, sid uint32, cutoff int64) error {
	if ts, rawVals, ok := c.rawRun(); ok {
		if ts[0] >= cutoff {
			if err := out.flush(); err != nil {
				return err
			}
			out.have, out.sid, out.last = true, sid, ts[len(ts)-1]
			out.w.addRawValues(sid, ts, rawVals)
			if out.w.err != nil {
				return out.w.err
			}
			return c.advance(len(ts))
		}
		first, _ := slices.BinarySearch(ts, cutoff)
		if first < len(ts) {
			words, err := c.decode.DecodeRawWords(rawVals, c.reader.part.kind, len(ts))
			if err != nil {
				return err
			}
			if err := out.add(sid, ts[first:], columncodec.Column{Kind: c.reader.part.kind, Words: words[first:]}); err != nil {
				return err
			}
		}
		return c.advance(len(ts))
	}
	ts, val := c.rows()
	first := 0
	if ts[0] < cutoff {
		first, _ = slices.BinarySearch(ts, cutoff)
	}
	if first < len(ts) {
		var err error
		if c.isTicks() {
			err = out.addTicks(sid, ts[first:], val.Words[first:])
		} else {
			err = out.add(sid, ts[first:], sliceRunColumn(val, first, len(ts)))
		}
		if err != nil {
			return err
		}
	}
	return c.advance(len(ts))
}

// mergeNonOverlapping 在输入 part 时间区间严格互不重叠（prev.maxTs < next.minTs）时运行。
// 使用无接口装箱的 []uint64 小顶堆，键为 (sid<<32 | 时间序order)，避免 container/heap 装箱与时间戳去重比较。
func mergeNonOverlapping(w *partWriter, ordered []*part, cutoff int64, perCursor, rawMinRows int, useTicks bool, places uint8, cancel *atomic.Bool) error {
	cursors := make([]*partCursor, 0, len(ordered))
	for _, p := range ordered {
		if cancel != nil && cancel.Load() {
			return errMergeCanceled
		}
		c, err := newMergeCursor(p, perCursor, rawMinRows, useTicks, places)
		if err != nil {
			return err
		}
		if c.ok() {
			cursors = append(cursors, c)
		}
	}
	out := newMergeOutput(w, useTicks, places)
	if len(cursors) == 0 {
		return nil
	}
	if len(cursors) == 1 {
		c := cursors[0]
		for c.ok() {
			if cancel != nil && cancel.Load() {
				return errMergeCanceled
			}
			if err := emitCursorRun(&out, c, c.sid(), cutoff); err != nil {
				return err
			}
		}
		return out.flush()
	}
	h := make([]uint64, len(cursors))
	for i, c := range cursors {
		h[i] = (uint64(c.sid()) << 32) | uint64(i)
	}
	for i := len(h)/2 - 1; i >= 0; i-- {
		siftDownUint64(h, i)
	}
	for len(h) > 0 {
		if cancel != nil && cancel.Load() {
			return errMergeCanceled
		}
		top := h[0]
		sid := uint32(top >> 32)
		order := uint32(top)
		c := cursors[order]
		for c.ok() && c.sid() == sid {
			if err := emitCursorRun(&out, c, sid, cutoff); err != nil {
				return err
			}
		}
		if c.ok() {
			h[0] = (uint64(c.sid()) << 32) | uint64(order)
			siftDownUint64(h, 0)
		} else {
			last := len(h) - 1
			h[0] = h[last]
			h = h[:last]
			if len(h) > 0 {
				siftDownUint64(h, 0)
			}
		}
	}
	return out.flush()
}

func mergeRows(w *partWriter, parts []*part, cutoff int64) error {
	return mergeRowsCancelable(w, parts, cutoff, nil)
}

func mergeRowsCancelable(w *partWriter, parts []*part, cutoff int64, cancel *atomic.Bool) error {
	active := make([]*part, 0, len(parts))
	for _, p := range parts {
		if p.kind != w.store.kind {
			return errCorrupt
		}
		if p.rows == 0 || p.maxTs < cutoff {
			continue
		}
		active = append(active, p)
	}
	if len(active) == 0 {
		return nil
	}
	perCursor := min(mergeReadBufMaxEach, mergeReadBufMaxTotal/len(active))
	useTicks := w.store.kind == columncodec.Float64 && w.store.valueOptions.Decimal && w.store.valueOptions.Strategy == columncodec.FrameTicks
	places := w.store.valueOptions.Places
	rawMinRows := 0
	if !qvp.VariablePayload(w.store.kind) {
		rawMinRows = mergeRawPassMinRows
	}
	slices.SortFunc(active, func(a, b *part) int {
		if c := cmp.Compare(a.minTs, b.minTs); c != 0 {
			return c
		}
		if c := cmp.Compare(a.maxTs, b.maxTs); c != 0 {
			return c
		}
		if c := cmp.Compare(a.seq, b.seq); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	strictNonOverlap := true
	for i := 1; i < len(active); i++ {
		if active[i-1].maxTs >= active[i].minTs {
			strictNonOverlap = false
			break
		}
	}
	if strictNonOverlap {
		return mergeNonOverlapping(w, active, cutoff, perCursor, rawMinRows, useTicks, places, cancel)
	}

	heads := make(cursorHeap, 0, len(active))
	for _, p := range active {
		if cancel != nil && cancel.Load() {
			return errMergeCanceled
		}
		c, err := newMergeCursor(p, perCursor, 0, useTicks, places)
		if err != nil {
			return err
		}
		if c.ok() {
			heads = append(heads, c)
		}
	}
	heap.Init(&heads)
	out := newMergeOutput(w, useTicks, places)
	for iter := 0; len(heads) > 0; iter++ {
		if cancel != nil && iter&63 == 0 && cancel.Load() {
			return errMergeCanceled
		}
		c := heads[0]
		ts, val := c.rows()
		n := heads.prefix(ts)
		first := 0
		if ts[0] < cutoff {
			first, _ = slices.BinarySearch(ts[:n], cutoff)
		}
		if first < n {
			var err error
			if c.isTicks() {
				err = out.addTicks(c.sid(), ts[first:n], val.Words[first:n])
			} else {
				err = out.add(c.sid(), ts[first:n], sliceRunColumn(val, first, n))
			}
			if err != nil {
				return err
			}
		}
		if err := c.advance(n); err != nil {
			return err
		}
		if c.ok() {
			heap.Fix(&heads, 0)
		} else {
			heap.Pop(&heads)
		}
	}
	return out.flush()
}

// mergeOutput 把同一序列的相邻碎片拼成整段后送入行组，避免每吐一小段就拆出多余的 QVC 列 run。
type mergeOutput struct {
	w       *partWriter
	sid     uint32
	last    int64
	have    bool
	isTicks bool
	scale   float64
	room    int
	TS      []int64
	val     []uint64
}

func newMergeOutput(w *partWriter, useTicks bool, places uint8) mergeOutput {
	var scale float64
	if useTicks {
		scale = math.Pow10(int(places))
	}
	return mergeOutput{w: w, scale: scale}
}

func (o *mergeOutput) flush() error {
	if len(o.TS) == 0 {
		// 较短的变长 run 可能仍留在 partWriter 的字节暂存区；
		// 必须先刷入行组，否则 mergeParts 会误判“所有输入行都已过期”。
		return o.w.flushPayload()
	}
	var err error
	if o.isTicks {
		err = o.w.g.AddFrameTicks(o.sid, o.TS, o.val)
	} else {
		err = o.w.g.AddStoredWords(o.sid, o.TS, o.val)
	}
	o.TS, o.val = o.TS[:0], o.val[:0]
	o.isTicks = false
	return err
}

func (o *mergeOutput) add(sid uint32, ts []int64, values columncodec.Column) error {
	return o.addRun(sid, ts, values, false)
}

func (o *mergeOutput) addTicks(sid uint32, ts []int64, ticks []uint64) error {
	return o.addRun(sid, ts, columncodec.Column{Kind: columncodec.Float64, Words: ticks}, true)
}

func (o *mergeOutput) addRun(sid uint32, ts []int64, values columncodec.Column, isTicks bool) error {
	if len(ts) == 0 {
		return nil
	}
	if o.have && sid == o.sid && ts[0] == o.last {
		values = sliceRunColumn(values, 1, len(ts))
		ts = ts[1:]
	}
	if len(ts) == 0 {
		return nil
	}
	if o.have && sid != o.sid {
		if err := o.flush(); err != nil {
			return err
		}
	}
	o.have, o.sid, o.last = true, sid, ts[len(ts)-1]
	if qvp.VariablePayload(values.Kind) {
		return o.w.addPayload(sid, ts, values.Text)
	}
	val := values.Words
	for len(ts) > 0 {
		if len(o.TS) == 0 {
			o.room = o.w.groupRoom()
			o.isTicks = isTicks
		} else if o.isTicks != isTicks {
			if o.isTicks {
				for i, q := range o.val {
					o.val[i] = math.Float64bits(float64(int64(q)) / o.scale)
				}
				o.isTicks = false
			}
		}
		n := min(len(ts), o.room-len(o.TS))
		start := len(o.val)
		o.TS, o.val = append(o.TS, ts[:n]...), append(o.val, val[:n]...)
		if !o.isTicks && isTicks {
			for i := start; i < len(o.val); i++ {
				o.val[i] = math.Float64bits(float64(int64(o.val[i])) / o.scale)
			}
		}
		if len(o.TS) == o.room {
			if err := o.flush(); err != nil {
				return err
			}
		}
		ts, val = ts[n:], val[n:]
	}
	return nil
}
