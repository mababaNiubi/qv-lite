package tsdb

import (
	"context"
)

// ─── Disk 侧：段/块迭代 ─────────────────────────────────────────────

// diskPointIter 按段、块顺序拉取单 tag 的磁盘点，任意时刻只解压一个块。每个
// 查询使用独立的 FileReader（旧路径共享段内可变 reader，在 dataBuf 与
// readEffectiveOffset 上竞态，且永久滞留最大块缓冲）。
type diskPointIter struct {
	table     *ssTable
	code      tagCode
	startTime int64
	endTime   int64
	ctx       context.Context
	ctxTick   int // next() 调用计数，用于批量 ctx 检查

	segments []FileSegment // 查询范围命中的段（构造时在段列表锁下快照）
	segIdx   int

	// 当前段状态。
	fs           FileSegment
	reader       FileReader // 每查询一个，跨段 rebind 复用
	readerOpened bool
	idx          *FileIndex
	positions    []int // 索引模式：idx.Blocks 内的位置表
	posIdx       int
	scanning     bool // true = 顺序扫描；false = 索引随机访问

	pack *PointDiskPack // 块解压 + 解码器池
	err  error          // 粘滞错误
}

// next 返回下一个磁盘点；ok=false 表示所有命中段均已读完。
func (d *diskPointIter) next() (Point, bool, error) {
	if d.err != nil {
		return Point{}, false, d.err
	}
	for {
		if d.ctx != nil {
			if d.ctxTick&ctxCheckMask == 0 {
				if err := d.ctx.Err(); err != nil {
					d.err = err
					return Point{}, false, err
				}
			}
			d.ctxTick++
		}
		if d.pack.Next() {
			tms, value := d.pack.Read()
			return Point{Tms: tms, V: value}, true, nil
		}
		// 当前块解完：取下一个命中块（无则整体结束）。
		d.pack.Reset()
		head, td, vd, err := d.nextBlock()
		if err != nil {
			d.err = err
			return Point{}, false, err
		}
		if head == nil {
			return Point{}, false, nil
		}
		if e := d.pack.AddSegment(td, vd); e != nil {
			d.err = e
			return Point{}, false, e
		}
	}
}

// nextBlock 前进到下一个命中块（复刻 forEachBlock 的索引-vs-扫描决策），返回
// 该块解压后的时间/值字节。
func (d *diskPointIter) nextBlock() (*SegmentHeader, []byte, []byte, error) {
	for {
		if d.fs == nil && !d.nextSegment() {
			return nil, nil, nil, nil
		}
		if d.scanning {
			// 顺序扫描：逐块 NextReadFilter（内部按 tag/时间窗过滤）。
			if !d.readerOpened {
				if err := d.reader.OpenReader(); err != nil {
					return nil, nil, nil, err
				}
				d.readerOpened = true
			}
			head, td, vd, err := d.reader.NextReadFilter(d.code, d.startTime, d.endTime, &d.table.tableInfo)
			if err != nil {
				return nil, nil, nil, err
			}
			if head == nil {
				d.endSegment()
				continue
			}
			return head, td, vd, nil
		}
		// 索引模式：按块位置随机访问。
		if d.posIdx < len(d.positions) {
			block := &d.idx.Blocks[d.positions[d.posIdx]]
			d.posIdx++
			head, td, vd, err := d.reader.ReadAt(block.Offset, &d.table.tableInfo)
			if err != nil {
				return nil, nil, nil, err
			}
			if head == nil {
				continue
			}
			return head, td, vd, nil
		}
		d.endSegment()
	}
}

// nextSegment 前进到下一个含命中块的段；无则返回 false。
func (d *diskPointIter) nextSegment() bool {
	d.endSegment()
	for d.segIdx < len(d.segments) {
		fs := d.segments[d.segIdx]
		d.segIdx++
		if fs == nil {
			continue
		}
		if d.bindSegment(fs) {
			return true
		}
	}
	return false
}

// scanWholeSegment reports whether a sequential segment scan beats indexed
// random access. Both conditions must hold: the matching blocks are a majority
// of the segment AND numerous enough that per-block index seeks dominate. The
// previous `||` form degenerated to a full segment scan whenever more than 100
// blocks matched, even if they were 0.1% of a large segment.
func scanWholeSegment(matching, total int) bool {
	return matching > total/2 && matching > 100
}

// bindSegment 为当前段选定读取模式（索引随机访问 vs 顺序扫描）并把每查询
// reader 绑定到该段文件。返回 false 表示该段与查询范围无交集（调用方继续找
// 下一段）。
func (d *diskPointIter) bindSegment(fs FileSegment) bool {
	idx := fs.GetIndex()
	if idx != nil && len(idx.Blocks) > 0 {
		if d.startTime > idx.MaxTime || d.endTime < idx.MinTime {
			return false
		}
		matching := idx.matchingBlockPositions(d.code, d.startTime, d.endTime)
		if len(matching) == 0 {
			return false
		}
		// 命中块占大多数**且**数量够多时，顺序扫描比按索引随机访问更划算；
		// 其余情况一律走索引，避免"少量命中 + 大段"被整段读取。
		if scanWholeSegment(len(matching), len(idx.Blocks)) {
			d.scanning = true
		} else {
			d.scanning = false
			d.idx = idx
			d.positions = matching
			d.posIdx = 0
		}
	} else {
		// 无索引：退化为顺序扫描。
		d.scanning = true
	}
	// 每查询一个 FileReader：首次创建，后续 rebind 到新段文件，块缓冲跨段复用
	//（历史共享 reader 路径跨查询滞留缓冲；逐块重建又实测拖慢大块重复查询）。
	if d.reader == nil {
		if seg, ok := fs.(*fileSegment); ok {
			d.reader = NewFileReader(seg.filePath, seg.compressor, d.table.fragmentation.readerCache)
		} else {
			// 非 fileSegment 实现：复用段对象自带的 reader。调用方必须保证该
			// reader 支持并发查询各自持有（生产代码仅 *fileSegment 走每查询
			// 新建路径，此分支用于其它 FileSegment 实现）。
			d.reader = fs.(FileReader)
		}
	} else if seg, ok := fs.(*fileSegment); ok {
		// 把每查询 reader 重绑定到本段文件。
		fr := d.reader.(*fileReader)
		fr.filePath = seg.filePath
		fr.compressor = seg.compressor
	}
	d.fs = fs
	return true
}

// endSegment 结束当前段：清理段级状态。reader 保持打开（OpenReader 下次会
// rebind 到新文件），只在 close() 统一释放。
func (d *diskPointIter) endSegment() {
	d.readerOpened = false
	d.fs = nil
	d.idx = nil
	d.positions = nil
	d.posIdx = 0
	d.scanning = false
}

// close 释放 reader 与解码器。
func (d *diskPointIter) close() {
	if d.reader != nil {
		d.reader.CloseReader()
	}
	d.readerOpened = false
	d.reader = nil
	d.fs = nil
	d.idx = nil
	d.positions = nil
	if d.pack != nil {
		d.pack.Reset()
	}
}

// newDiskIter 构造 disk 源：在段列表锁下快照命中段（表查询锁持有期间始终有效）。
func newDiskIter(s *ssTable, code tagCode, startTime, endTime int64, ctx context.Context) *diskPointIter {
	disk := &diskPointIter{
		table:     s,
		code:      code,
		startTime: startTime,
		endTime:   endTime,
		ctx:       ctx,
		pack:      NewPointDiskPack(s.tableInfo.Structure, startTime, endTime),
	}
	s.fragmentation.RangeFromTime(startTime, endTime, func(fs FileSegment) bool {
		disk.segments = append(disk.segments, fs)
		return true
	})
	return disk
}
