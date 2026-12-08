package engine

import (
	"container/heap"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// Cursors are ordered by series, timestamp, and newest extent on ties.
// Each cursor owns only its current group and a decompression buffer.
type cursorHeap []*partCursor

func (h cursorHeap) Len() int      { return len(h) }
func (h cursorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h cursorHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.sid() != b.sid() {
		return a.sid() < b.sid()
	}
	at, bt := a.TS[a.runs[a.cur].off+a.pos], b.TS[b.runs[b.cur].off+b.pos]
	if at != bt {
		return at < bt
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

// Take the whole run when possible. At an overlap consume through the
// last timestamp strictly before the next cursor; ties take one row.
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

func mergeRows(w *partWriter, parts []*part, cutoff int64) error {
	heads := make(cursorHeap, 0, len(parts))
	for _, p := range parts {
		if qvp.ScalarKind(p.kind) != qvp.ScalarKind(w.store.kind) {
			return errCorrupt
		}
		if p.maxTs < cutoff {
			continue
		}
		c := &partCursor{reader: newPartReader(p, new(readBuf))}
		if err := c.load(); err != nil {
			return err
		}
		if c.ok() {
			heads = append(heads, c)
		}
	}
	heap.Init(&heads)
	out := mergeOutput{w: w}
	for len(heads) > 0 {
		c := heads[0]
		ts, val := c.rows()
		n := heads.prefix(ts)
		first := 0
		if ts[0] < cutoff {
			first, _ = slices.BinarySearch(ts[:n], cutoff)
		}
		if err := out.add(c.sid(), ts[first:n], sliceRunColumn(val, first, n)); err != nil {
			return err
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

// Join adjacent slices of the same series into one QVC column per group.
type mergeOutput struct {
	w    *partWriter
	sid  uint32
	last int64
	have bool
	room int
	TS   []int64
	val  []uint64
}

func (o *mergeOutput) flush() error {
	if len(o.TS) == 0 {
		// A short variable-width run can still belong to the writer's byte
		// staging buffer. Publish it to the group before mergeParts decides
		// whether every input row expired.
		return o.w.flushText()
	}
	err := o.w.g.AddWords(o.sid, o.TS, o.val)
	o.TS, o.val = o.TS[:0], o.val[:0]
	return err
}

func (o *mergeOutput) add(sid uint32, ts []int64, values columncodec.Column) error {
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
		return o.w.addText(sid, ts, values.Text)
	}
	val := values.Words
	for len(ts) > 0 {
		if len(o.TS) == 0 {
			o.room = o.w.groupRoom()
		}
		n := min(len(ts), o.room-len(o.TS))
		o.TS, o.val = append(o.TS, ts[:n]...), append(o.val, val[:n]...)
		if len(o.TS) == o.room {
			if err := o.flush(); err != nil {
				return err
			}
		}
		ts, val = ts[n:], val[n:]
	}
	return nil
}
