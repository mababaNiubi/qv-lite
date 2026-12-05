package tsdbv2

// mergeRun is one series' rows inside the row group a cursor has loaded.
type mergeRun struct {
	sid    uint32
	off, n int
}

// partCursor walks a part in (series, timestamp) order, one row group at a
// time. Parts are written in that order, so the walk is sequential.
type partCursor struct {
	reader partReader
	entry  int        // next directory entry to load
	runs   []mergeRun // runs of the loaded row group
	ts     []int64    // their rows, concatenated
	val    []float64
	pos    int // consumed rows in the current run
	cur    int // run handed out next
}

// load makes the next run available, reading the next row group, and the
// next frame when the group needs one.
func (c *partCursor) load() error {
	dir := &c.reader.part.dir
	for c.cur >= len(c.runs) {
		if c.entry >= dir.n {
			return nil
		}
		c.runs, c.ts, c.val = c.runs[:0], c.ts[:0], c.val[:0]
		err := c.reader.visitGroup(dir.group(c.entry), false, 0, func(sid uint32, ts []int64, val []float64) {
			c.runs = append(c.runs, mergeRun{sid, len(c.ts), len(ts)})
			c.ts = append(c.ts, ts...)
			c.val = append(c.val, val...)
		})
		if err != nil {
			return err
		}
		c.entry++
		c.cur = 0
	}
	return nil
}

func (c *partCursor) ok() bool { return c.cur < len(c.runs) }

func (c *partCursor) sid() uint32 { return c.runs[c.cur].sid }

func (c *partCursor) rows() ([]int64, []float64) {
	r := c.runs[c.cur]
	return c.ts[r.off+c.pos : r.off+r.n], c.val[r.off+c.pos : r.off+r.n]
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
