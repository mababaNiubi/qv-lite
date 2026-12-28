package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"

// mergeRun 表示当前已解码行组中属于某一条序列的连续行区间。
// tsOff 与 valOff 分别记录 TS 与值切片起点，允许同一行组混排直搬段（rawVals 非空）与解码段。
type mergeRun struct {
	sid           uint32
	tsOff, valOff int
	n             int
	rawVals       []byte // 非空时指向只读帧缓冲 raw 中的 QVC 值列，下次 load() 前保持不可变
	isTicks       bool   // 为 true 时 val.Words 中存放的是同精度 frameTicks 整数刻度
}

// partCursor 按 (sid, timestamp) 顺序逐行组流式遍历一个 part（part 写入时即按该顺序排列）。
type partCursor struct {
	reader     partReader
	decode     qvp.MergeScratch
	rawMinRows int        // >0 时对行数 >= 该阈值的定长 run 跳过值解码、原样直搬
	useTicks   bool       // 为 true 时优先走同精度 frameTicks 整数刻度直通
	places     uint8      // useTicks 对应的十进制小数位数
	entry      int        // 下一个待加载的目录项下标
	runs       []mergeRun // 当前已加载行组内的各序列 run
	TS         []int64    // 当前行组拼接后的时间戳切片
	val        columncodec.Column
	pos        int // 当前 run 已消费行数
	cur        int // 当前正在吐出的 run 下标
}

// load 确保当前有可消费的 run；需要时读取下一行组或下一压缩帧。
func (c *partCursor) load() error {
	dir := &c.reader.part.dir
	for c.cur >= len(c.runs) {
		if c.entry >= dir.N {
			return nil
		}
		var prevSID uint32
		var prevEnd int64
		havePrev := len(c.runs) > 0
		if havePrev {
			prevSID = c.runs[len(c.runs)-1].sid
			prevEnd = c.TS[len(c.TS)-1]
		}
		clear(c.val.Text) // 清空旧字符串指针，使上一行组的文本可被 GC 回收
		c.val.Words, c.val.Text = c.val.Words[:0], c.val.Text[:0]
		c.runs, c.TS = c.runs[:0], c.TS[:0]
		group := groupAt(dir, c.entry)
		raw, err := c.reader.groupData(group)
		if err != nil {
			return err
		}
		err = c.decode.DecodeMergeColumns(raw, c.reader.part.kind, c.rawMinRows, c.useTicks, c.places, func(sid uint32, ts []int64, val columncodec.Column, rawValues []byte, isTicks bool) {
			tsOff := len(c.TS)
			c.TS = append(c.TS, ts...)
			c.val.Kind = val.Kind
			if len(rawValues) > 0 {
				c.runs = append(c.runs, mergeRun{sid: sid, tsOff: tsOff, n: len(ts), rawVals: rawValues})
				return
			}
			valOff := len(c.val.Words)
			if qvp.VariablePayload(val.Kind) {
				valOff = len(c.val.Text)
			}
			c.runs = append(c.runs, mergeRun{sid: sid, tsOff: tsOff, valOff: valOff, n: len(ts), isTicks: isTicks})
			c.val.Words = append(c.val.Words, val.Words...)
			c.val.Text = append(c.val.Text, val.Text...)
		})
		if err != nil {
			return c.reader.groupError(group, err)
		}
		if havePrev && (len(c.runs) == 0 || c.runs[0].sid < prevSID || c.runs[0].sid == prevSID && c.TS[0] <= prevEnd) {
			return errCorrupt
		}
		c.entry++
		c.cur = 0
	}
	return nil
}

func (c *partCursor) ok() bool { return c.cur < len(c.runs) }

func (c *partCursor) sid() uint32 { return c.runs[c.cur].sid }

func (c *partCursor) isTicks() bool { return c.runs[c.cur].isTicks }

func (c *partCursor) rawRun() ([]int64, []byte, bool) {
	r := c.runs[c.cur]
	if len(r.rawVals) == 0 || c.pos != 0 {
		return nil, nil, false
	}
	return c.TS[r.tsOff : r.tsOff+r.n], r.rawVals, true
}

func (c *partCursor) rows() ([]int64, columncodec.Column) {
	r := c.runs[c.cur]
	return c.TS[r.tsOff+c.pos : r.tsOff+r.n], sliceRunColumn(c.val, r.valOff+c.pos, r.valOff+r.n)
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
