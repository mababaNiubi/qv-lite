package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"

// mergeRun is one series' rows inside the row group a cursor has loaded.
type mergeRun struct {
	sid    uint32
	off, n int
}

// partCursor walks a part in (series, timestamp) order, one row group at a
// time. Parts are written in that order, so the walk is sequential.
type partCursor struct {
	reader partReader
	decode qvp.MergeScratch
	entry  int        // next directory entry to load
	runs   []mergeRun // runs of the loaded row group
	TS     []int64    // their rows, concatenated
	val    columncodec.Column
	pos    int // consumed rows in the current run
	cur    int // run handed out next
}

// load makes the next run available, reading the next row group, and the
// next frame when the group needs one.
func (c *partCursor) load() error {
	dir := &c.reader.part.dir
	for c.cur >= len(c.runs) {
		if c.entry >= dir.N {
			return nil
		}
		clear(c.val.Text) // allow strings from the previous group to be collected
		c.val.Words, c.val.Text = c.val.Words[:0], c.val.Text[:0]
		c.runs, c.TS = c.runs[:0], c.TS[:0]
		group := groupAt(dir, c.entry)
		raw, err := c.reader.groupData(group)
		if err != nil {
			return err
		}
		err = c.decode.DecodeColumns(raw, c.reader.part.kind, func(sid uint32, ts []int64, val columncodec.Column) {
			c.runs = append(c.runs, mergeRun{sid, len(c.TS), len(ts)})
			c.TS = append(c.TS, ts...)
			c.val.Kind = val.Kind
			c.val.Words = append(c.val.Words, val.Words...)
			c.val.Text = append(c.val.Text, val.Text...)
		})
		if err != nil {
			return c.reader.groupError(group, err)
		}
		c.entry++
		c.cur = 0
	}
	return nil
}

func (c *partCursor) ok() bool { return c.cur < len(c.runs) }

func (c *partCursor) sid() uint32 { return c.runs[c.cur].sid }

func (c *partCursor) rows() ([]int64, columncodec.Column) {
	r := c.runs[c.cur]
	return c.TS[r.off+c.pos : r.off+r.n], sliceRunColumn(c.val, r.off+c.pos, r.off+r.n)
}

func sliceRunColumn(col columncodec.Column, start, end int) columncodec.Column {
	if qvp.VariablePayload(col.Kind) {
		col.Text = col.Text[start:end]
	} else {
		col.Words = col.Words[start:end]
	}
	return col
}

func (c *partCursor) advance(n int) error {
	c.pos += n
	if c.pos < c.runs[c.cur].n {
		return nil
	}
	c.cur++
	c.pos = 0
	return c.load()
}
