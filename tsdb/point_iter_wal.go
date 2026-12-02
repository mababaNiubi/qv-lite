package tsdb

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"os"
	"sort"
)

// ─── WAL 侧：迭代 ─────────────────────────────────────────────

// walPointIter 按时间序流式输出单 tag 的 WAL 点，不物化结果。当任一文件保留
// 了乱序数据时退化为「收集-排序」回退（与旧 ReadByTime 语义一致，内存上限 =
// 该查询命中的 WAL 点数）。
type walPointIter struct {
	snap      walTagSnapshot
	tag       tagCode
	startTime int64
	endTime   int64

	// ctx 每 ctxCheckMask+1 次调用批量检查一次（逐点原子读在 1M 点规模下约
	// 多花 5-10ms）。
	ctx     context.Context
	ctxTick int

	// needsSort 回退：全量收集并排序后的命中点。
	sorted    []Point
	sortedIdx int

	// snap.files 上的流式游标。
	fileIdx   int     // 当前文件
	chunkIdx  int     // 当前文件内的 chunk
	posIdx    int     // 当前 chunk 内的位置（索引模式指向 positions，扫描模式指向 keys）
	positions []int32 // 当前 chunk 的惰性索引位置表（nil = 扫描模式）

	// CloseBuffer（重读文件）流式状态。每个文件独立打开，文件切换时关闭旧句柄
	// 并重置 remaining —— 曾因复用句柄导致快照首文件之后的文件被静默跳过。
	f           *os.File
	br          *bufio.Reader
	curFileName string // 当前已打开的文件名
	remaining   int64  // 当前文件剩余待读字节数（按快照长度约束）
	dataBuf     []byte // 记录解码复用缓冲（跨文件/记录复用）

	err error // 粘滞错误：首次出错后所有 next 直接返回它
}

// newWalPointIter builds the WAL side of a query from snap; a snapshot with no
// out-of-order file takes the streaming path.
func newWalPointIter(snap walTagSnapshot, tag tagCode, startTime, endTime int64, ctx context.Context) *walPointIter {
	w := &walPointIter{
		snap:      snap,
		tag:       tag,
		startTime: startTime,
		endTime:   endTime,
		ctx:       ctx,
	}
	if !snap.anyNeedsSort {
		// 常规（全部有序）路径：直接流式迭代。
		return w
	}
	// 罕见乱序路径：与旧 ReadByTime 语义一致 —— 收集全部命中点后全局排序。
	for i := range snap.files {
		file := &snap.files[i]
		if file.closeBuffer {
			w.collectFile(file)
			continue
		}
		for c := range file.chunks {
			w.appendSortedChunk(file, c)
		}
	}
	sort.Slice(w.sorted, func(i, j int) bool { return w.sorted[i].Tms < w.sorted[j].Tms })
	return w
}

// next 返回下一个命中点；ok=false 表示流已耗尽。
func (w *walPointIter) next() (Point, bool, error) {
	if w.err != nil {
		return Point{}, false, w.err
	}
	if w.ctx != nil {
		if w.ctxTick&ctxCheckMask == 0 {
			if err := w.ctx.Err(); err != nil {
				w.err = err
				return Point{}, false, err
			}
		}
		w.ctxTick++
	}
	if w.sorted != nil {
		// 乱序回退：直接吐出排序缓冲。
		if w.sortedIdx < len(w.sorted) {
			p := w.sorted[w.sortedIdx]
			w.sortedIdx++
			return p, true, nil
		}
		return Point{}, false, nil
	}
	for w.fileIdx < len(w.snap.files) {
		file := &w.snap.files[w.fileIdx]
		if file.closeBuffer {
			p, ok, err := w.nextFromFile(file)
			if err != nil {
				w.err = err
				return Point{}, false, err
			}
			if ok {
				return p, true, nil
			}
			w.fileIdx++ // 当前文件读尽：换下一个
			continue
		}
		// 缓冲模式：逐 chunk 迭代（索引优先、扫描兜底）。
		if p, ok := w.nextBufferedFile(file); ok {
			return p, true, nil
		}
		// 当前文件耗尽：重置 chunk 游标并换下一个文件。
		w.fileIdx++
		w.chunkIdx = 0
		w.posIdx = 0
		w.positions = nil
	}
	return Point{}, false, nil
}

// nextBufferedFile 消费当前文件（CloseBuffer 关闭、走内存 chunk）。返回
// (点, true) 表示命中；返回 (_, false) 表示文件已耗尽，调用方推进 fileIdx。
func (w *walPointIter) nextBufferedFile(file *walTagFileSnapshot) (Point, bool) {
	for w.chunkIdx < len(file.chunks) {
		chunk := &file.chunks[w.chunkIdx]
		if w.positions != nil {
			// 索引模式：按惰性索引的位置表取点；表耗尽或整块在时间窗外则进入
			// 下一 chunk。
			if p, ok := w.nextIndexedChunk(file, chunk); ok {
				return p, true
			}
			w.endChunk()
			continue
		}
		// 完整 chunk 优先建立/复用惰性 tag 索引；快照时仍在增长的 active chunk
		// 永远直接扫描。
		if w.tryLazyIndex(file) {
			continue
		}
		// 扫描兜底：逐条比对 key 与时间窗。
		if p, ok := w.nextScannedChunk(chunk); ok {
			return p, true
		}
		w.endChunk()
	}
	return Point{}, false
}

// nextIndexedChunk 从惰性索引位置表取出当前 chunk 的下一个命中点。有序文件的
// 位置按时间单调：可先用首/尾位置的时间戳整块跳过，超出查询终点即提前结束
// 本块。
func (w *walPointIter) nextIndexedChunk(file *walTagFileSnapshot, chunk *walTagChunkSnapshot) (Point, bool) {
	ordered := !file.needsSort
	if ordered && len(w.positions) > 0 {
		if chunk.timestamps[w.positions[0]] > w.endTime ||
			chunk.timestamps[w.positions[len(w.positions)-1]] < w.startTime {
			return Point{}, false // 整块在查询窗外
		}
	}
	for w.posIdx < len(w.positions) {
		j := w.positions[w.posIdx]
		w.posIdx++
		ts := chunk.timestamps[j]
		if ts > w.endTime {
			if ordered {
				return Point{}, false // 单调：后续位置时间更大，提前结束本块
			}
			continue
		}
		if ts < w.startTime {
			continue
		}
		return Point{Tms: ts, V: chunk.values[j]}, true
	}
	return Point{}, false
}

// tryLazyIndex 为当前完整 chunk 建立（或复用）惰性 tag 索引。返回 true 表示
// 调用方应重启 chunk 循环：可能已切到索引模式，也可能因本块无该 tag 而前进到
// 下一 chunk。返回 false 表示无索引可用（转扫描兜底）。
func (w *walPointIter) tryLazyIndex(file *walTagFileSnapshot) bool {
	if file.rb == nil || w.chunkIdx >= file.indexable {
		return false
	}
	idx := file.rb.tagIndex(w.chunkIdx, file.chunks[w.chunkIdx].keys)
	if idx == nil {
		return false
	}
	if pos := idx[w.tag]; len(pos) > 0 {
		w.positions = pos
		w.posIdx = 0
		return true
	}
	w.chunkIdx++ // 已建索引且本块无该 tag：直接跳过
	w.posIdx = 0
	return true
}

// nextScannedChunk 顺序扫描 chunk 的 key/时间/值，返回下一个命中点。
func (w *walPointIter) nextScannedChunk(chunk *walTagChunkSnapshot) (Point, bool) {
	for w.posIdx < len(chunk.keys) {
		key := chunk.keys[w.posIdx]
		ts := chunk.timestamps[w.posIdx]
		val := chunk.values[w.posIdx]
		w.posIdx++
		if key != w.tag || ts < w.startTime || ts > w.endTime {
			continue
		}
		return Point{Tms: ts, V: val}, true
	}
	return Point{}, false
}

// endChunk 结束当前 chunk：清索引状态并前进到下一 chunk。
func (w *walPointIter) endChunk() {
	w.positions = nil
	w.chunkIdx++
	w.posIdx = 0
}

// nextFromFile 从 WAL 文件流式读记录（CloseBuffer 模式），只读到快照长度为止，
// 以免观察到并发写者的半条尾部记录。每个文件独立打开：文件切换时必须关闭旧
// 句柄并重置 remaining —— 曾因复用句柄导致快照首文件之后的文件被静默跳过
// （连续性尾部丢点、且不报任何错误）。
//
// 记录帧循环刻意内联（不抽公共函数）：实测每记录函数调用比内联慢约 3.5ns，
// 在 CloseBuffer 读路径（E2E ≈105ns/点）上约 3%。collectFile（冷路径）复用
// readWalRecord。
func (w *walPointIter) nextFromFile(file *walTagFileSnapshot) (Point, bool, error) {
	if w.f == nil || w.curFileName != file.fileName {
		if w.f != nil {
			_ = w.f.Close()
			w.f = nil
		}
		f, err := os.Open(file.fileName)
		if err != nil {
			return Point{}, false, err
		}
		w.f = f
		w.br = bufio.NewReader(f)
		w.remaining = file.length
		w.curFileName = file.fileName
		if cap(w.dataBuf) < 64*1024 {
			w.dataBuf = make([]byte, 64*1024)
		}
	}
	for w.remaining > 0 {
		var lenBuf [4]byte
		if _, err := io.ReadFull(w.br, lenBuf[:]); err != nil {
			return Point{}, false, err
		}
		w.remaining -= 4
		length := binary.BigEndian.Uint32(lenBuf[:])
		if length <= 12 {
			return Point{}, false, ErrorWALDataCorruption
		}
		if int(length) > cap(w.dataBuf) {
			w.dataBuf = make([]byte, length)
		}
		data := w.dataBuf[:length]
		if _, err := io.ReadFull(w.br, data); err != nil {
			return Point{}, false, err
		}
		w.remaining -= int64(length)
		key := tagCode(binary.BigEndian.Uint32(data[0:4]))
		ts := int64(binary.BigEndian.Uint64(data[4:12]))
		if key != w.tag || ts < w.startTime || ts > w.endTime {
			continue
		}
		value, _, err := unmarshalWalValue(data[12:])
		if err != nil {
			return Point{}, false, err
		}
		return Point{Tms: ts, V: value}, true, nil
	}
	return Point{}, false, nil
}

// collectFile 把单个 WAL 文件中命中 tag 与时间窗的点收集进 sorted 回退缓冲
// （CloseBuffer + 乱序路径）。
func (w *walPointIter) collectFile(file *walTagFileSnapshot) {
	f, err := os.Open(file.fileName)
	if err != nil {
		w.err = err
		return
	}
	defer f.Close()
	br := bufio.NewReader(f)
	remaining := file.length
	var data []byte
	for remaining > 0 {
		key, ts, payload, err := readWalRecord(br, &remaining, &data)
		if err != nil {
			w.err = err
			return
		}
		if key != w.tag || ts < w.startTime || ts > w.endTime {
			continue
		}
		value, _, err := unmarshalWalValue(payload)
		if err != nil {
			w.err = err
			return
		}
		w.sorted = append(w.sorted, Point{Tms: ts, V: value})
	}
}

// appendSortedChunk 把单个 chunk 中命中 tag 与时间窗的点追加进 sorted 缓冲
// （乱序回退路径；与流式路径共用惰性索引）。
func (w *walPointIter) appendSortedChunk(file *walTagFileSnapshot, c int) {
	chunk := &file.chunks[c]
	if file.rb != nil && c < file.indexable {
		if idx := file.rb.tagIndex(c, file.chunks[c].keys); idx != nil {
			for _, j := range idx[w.tag] {
				ts := chunk.timestamps[j]
				if ts >= w.startTime && ts <= w.endTime {
					w.sorted = append(w.sorted, Point{Tms: ts, V: chunk.values[j]})
				}
			}
			return
		}
	}
	for j := range chunk.keys {
		if chunk.keys[j] != w.tag {
			continue
		}
		ts := chunk.timestamps[j]
		if ts >= w.startTime && ts <= w.endTime {
			w.sorted = append(w.sorted, Point{Tms: ts, V: chunk.values[j]})
		}
	}
}

// close 释放已打开的 WAL 文件句柄（如有）。
func (w *walPointIter) close() {
	if w.f != nil {
		_ = w.f.Close()
		w.f = nil
	}
}
