package engine

import (
	"fmt"
	"slices"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// Keep only a single run in staging. Time deltas use at most 10 bytes,
// text lengths up to 3, and tile tags at most one per row. The extra
// allowance covers the QVC header, time header and sparse run directory.
const textRowOverhead = 16
const textRunOverhead = 96

type textRunBuffer struct {
	sid       uint32
	ts        []int64
	values    []string
	estimated int
}

func (pw *partWriter) addMemText(sid uint32, rows []row, buf *flushScratch, source []string) error {
	for len(rows) > 0 {
		n := min(len(rows), pw.groupRows)
		text := slices.Grow(buf.text[:0], n)[:n]
		buf.text = text
		for i, r := range rows[:n] {
			if r.word >= uint64(len(source)) {
				clear(text)
				return errCorrupt
			}
			buf.ts[i], text[i] = r.ts, source[r.word]
		}
		err := pw.addText(sid, buf.ts[:n], text)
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
func (pw *partWriter) addText(sid uint32, ts []int64, values []string) error {
	if len(ts) != len(values) || !variablePayload(pw.store.kind) {
		return errCorrupt
	}
	r := &pw.text
	if len(r.ts) > 0 && sid != r.sid {
		if err := pw.flushText(); err != nil {
			return err
		}
	}
	r.sid = sid
	for len(ts) > 0 {
		room := pw.groupRoom() - len(r.ts)
		budget := defaultGroupRaw - pw.g.rawLen() - textRunOverhead - r.estimated
		n, cost := 0, 0
		for n < min(room, len(ts)) {
			size := len(values[n])
			if size > payloadLimit(pw.store.kind) {
				return fmt.Errorf("tsdbv2: value exceeds %d bytes", payloadLimit(pw.store.kind))
			}
			next := size + textRowOverhead
			if cost+next > budget && (n > 0 || len(r.ts) > 0 || pw.g.rows > 0) {
				break
			}
			cost += next
			n++
		}
		r.ts = append(r.ts, ts[:n]...)
		r.values = append(r.values, values[:n]...)
		r.estimated += cost
		ts, values = ts[n:], values[n:]
		if len(ts) > 0 || n == room || cost >= budget {
			if err := pw.flushText(); err != nil {
				return err
			}
			pw.closeGroup()
		}
	}
	return nil
}

func (pw *partWriter) flushText() error {
	r := &pw.text
	if len(r.ts) == 0 {
		return nil
	}
	g := &pw.g
	var values []byte
	var err error
	if pw.store.kind == columncodec.String {
		values, err = g.valueEncoder.encoder.Append(g.vals, columncodec.Column{Kind: columncodec.String, Text: r.values}, g.valueEncoder.options)
	} else {
		room := maxPartFrameRaw - g.rawLen() - textRunOverhead - 10*len(r.ts)
		values, err = g.valueEncoder.appendCompound(g.vals, r.values, room)
	}
	if err == nil {
		g.finishRun(r.sid, r.ts, values)
	}
	clear(r.values)
	r.values, r.ts, r.estimated = r.values[:0], r.ts[:0], 0
	return err
}
