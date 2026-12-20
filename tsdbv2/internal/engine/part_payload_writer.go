package engine

import (
	"fmt"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// 本文件负责把变长载荷表（String / Dynamic / Structure）的 run 暂存并切分写入行组。
// 单个超目标值独占一个行组和帧；时间差、长度和块标记的预估开销分别留 16B/行、96B/run。
const textRowOverhead = 16
const textRunOverhead = 96

type payloadRunBuffer struct {
	sid       uint32
	TS        []int64
	values    []string
	estimated int
}

func (pw *partWriter) addMemPayload(sid uint32, rows []row, buf *flushScratch, source []string) error {
	for len(rows) > 0 {
		n := min(len(rows), pw.groupRows)
		text := slices.Grow(buf.text[:0], n)[:n]
		buf.text = text
		for i, r := range rows[:n] {
			if r.Word >= uint64(len(source)) {
				clear(text)
				return errCorrupt
			}
			buf.TS[i], text[i] = r.TS, source[r.Word]
		}
		err := pw.addPayload(sid, buf.TS[:n], text)
		clear(text)
		if err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// addText joins adjacent input slices for a series from either flush or
// merge. A single oversized-for-target value gets its own group and frame.
func (pw *partWriter) addPayload(sid uint32, ts []int64, values []string) error {
	if len(ts) != len(values) || !qvp.VariablePayload(pw.store.kind) {
		return errCorrupt
	}
	r := &pw.text
	if len(r.TS) > 0 && sid != r.sid {
		if err := pw.flushPayload(); err != nil {
			return err
		}
	}
	r.sid = sid
	for len(ts) > 0 {
		room := pw.groupRoom() - len(r.TS)
		budget := qvp.GroupTarget - pw.g.RawLen() - textRunOverhead - r.estimated
		n, cost := 0, 0
		for n < min(room, len(ts)) {
			size := len(values[n])
			if size > qvp.PayloadLimit(pw.store.kind) {
				return fmt.Errorf("tsdbv2: value exceeds %d bytes", qvp.PayloadLimit(pw.store.kind))
			}
			next := size + textRowOverhead
			if cost+next > budget && (n > 0 || len(r.TS) > 0 || pw.g.Rows() > 0) {
				break
			}
			cost += next
			n++
		}
		r.TS = append(r.TS, ts[:n]...)
		r.values = append(r.values, values[:n]...)
		r.estimated += cost
		ts, values = ts[n:], values[n:]
		if len(ts) > 0 || n == room || cost >= budget {
			if err := pw.flushPayload(); err != nil {
				return err
			}
			pw.closeGroup()
		}
	}
	return nil
}

func (pw *partWriter) flushPayload() error {
	r := &pw.text
	if len(r.TS) == 0 {
		return nil
	}
	g := &pw.g
	room := qvp.FrameLimit - g.RawLen() - textRunOverhead - 10*len(r.TS)
	err := g.AddText(r.sid, r.TS, r.values, room)
	clear(r.values)
	r.values, r.TS, r.estimated = r.values[:0], r.TS[:0], 0
	return err
}
