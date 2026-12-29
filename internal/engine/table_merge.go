package engine

import (
	"cmp"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
)

// 本文件管理单分区异步分级合并（tier-k8-r8）与背压协调；流式归并见 part_merge_cursor.go / part_merge_rows.go。
//
// 核心不变量：
//   - 连续切片铁律：每次合并只选同一分区按 (seq desc, id desc) 排列的连续切片 parts[lo:hi]，
//     合并产物继承 seq = selected[0].seq（所选集合最大顺序号），绝不跨越中间顺序号以免旧值复活。
//   - tier-k8-r8（maxParts >= 8）：扫连续 8 区窗口，若 w[7] <= 4*w[3]（抗 1–3 个极小碎区毒化）即选中；
//     超过硬上限 maxParts 且无均衡窗口时，退化为总行数最小的连续 min(8, len) 窗口保证必然缩减。
//     maxParts < 8 时沿用整分区折叠语义，兼容既有小阈值测试。
//   - 异步与分代：刷盘提交后立即释放 WriteBufferBytes 内存表引用，再仅当分区超硬上限时等待背压；
//     分层模式下合并产物不设为 a.active[pid]，防止后续 L0 追加进长寿 L1/L2 文件导致死字节无法回收。
//   - 掉电与并发 Expire：归并全程在 mergeMu 锁外执行并单独持有所选 Part 的引用；提交前短持 mergeMu 复核全部
//     selected 仍在 cur.parts 中且重新检查 expireBefore，若任一输入已被并发 Expire 移出则放弃提交。
//   - 可取消关闭：stopMerge 置 cancel=true，归并循环尽快退出并清理未提交 .qvp，不阻塞嵌入端快速关表。

const mergeTierFanout = 8

var errMergeCanceled = errors.New("tsdbv2: merge canceled")

// tableMerge 保存单表唯一后台合并协程的队列与取消状态。
type tableMerge struct {
	mu      sync.Mutex
	cond    *sync.Cond
	pending map[uint64]struct{}
	started bool
	running bool
	closing bool
	cancel  atomic.Bool
	err     error
}

// pickMergeParts 从按 (seq desc, id desc) 排列的单分区 part 列表中选出一段连续切片进行合并。
func pickMergeParts(parts []*part, maxParts int) []*part {
	if len(parts) == 0 {
		return nil
	}
	if maxParts < mergeTierFanout {
		if len(parts) > maxParts {
			return parts
		}
		return nil
	}
	if len(parts) >= mergeTierFanout {
		var w [mergeTierFanout]uint64
		for lo := 0; lo <= len(parts)-mergeTierFanout; lo++ {
			for k := range mergeTierFanout {
				w[k] = max(uint64(parts[lo+k].rows), 1)
			}
			slices.Sort(w[:])
			if w[mergeTierFanout-1] <= 4*w[3] {
				return parts[lo : lo+mergeTierFanout]
			}
		}
	}
	if len(parts) <= maxParts {
		return nil
	}
	// 硬上限兜底：选总行数最小的连续窗口，保证必然缩减区数且避免把最大历史区拉进来。
	size := min(mergeTierFanout, len(parts))
	bestLo := 0
	var bestSum uint64
	for k := range size {
		bestSum += max(uint64(parts[k].rows), 1)
	}
	curSum := bestSum
	for lo := 1; lo <= len(parts)-size; lo++ {
		curSum -= max(uint64(parts[lo-1].rows), 1)
		curSum += max(uint64(parts[lo+size-1].rows), 1)
		if curSum < bestSum {
			bestSum = curSum
			bestLo = lo
		}
	}
	return parts[bestLo : bestLo+size]
}

func (tbl *Table) mergeErr() error {
	tbl.merge.mu.Lock()
	defer tbl.merge.mu.Unlock()
	return tbl.merge.err
}

func (tbl *Table) stopMerge() {
	tbl.merge.cancel.Store(true)
	tbl.merge.mu.Lock()
	tbl.merge.closing = true
	clear(tbl.merge.pending)
	tbl.merge.cond.Broadcast()
	tbl.merge.mu.Unlock()
}

// scheduleMerge 在刷盘提交完成后安排合并：
// 运行期投递给后台 mergeLoop；启动回放期（!started）同步执行以防死锁。
func (tbl *Table) scheduleMerge(pids []uint64) error {
	if len(pids) == 0 {
		return nil
	}
	tbl.merge.mu.Lock()
	if tbl.merge.started {
		if !tbl.merge.closing && tbl.merge.err == nil {
			for _, pid := range pids {
				tbl.merge.pending[pid] = struct{}{}
			}
			tbl.merge.cond.Broadcast()
		}
		tbl.merge.mu.Unlock()
		return nil
	}
	tbl.merge.mu.Unlock()
	for _, pid := range pids {
		for {
			more, err := tbl.mergeOneStep(pid)
			if err != nil {
				if errors.Is(err, errMergeCanceled) {
					return nil
				}
				return err
			}
			if !more {
				break
			}
		}
	}
	return nil
}

// partitionsOverMax 返回 pids 中当前生效 part 数严格超过 maxParts 的分区。
func (tbl *Table) partitionsOverMax(pids []uint64) []uint64 {
	snap := tbl.view.current.Load()
	if snap == nil || len(snap.parts) <= tbl.opts.maxParts {
		return nil
	}
	var over []uint64
	for _, pid := range pids {
		n := countPartitionParts(snap.parts, pid)
		if n > tbl.opts.maxParts {
			over = append(over, pid)
		}
	}
	return over
}

func countPartitionParts(parts []*part, pid uint64) int {
	lo, _ := slices.BinarySearchFunc(parts, pid, func(p *part, target uint64) int { return cmp.Compare(p.pid, target) })
	hi := lo
	for hi < len(parts) && parts[hi].pid == pid {
		hi++
	}
	return hi - lo
}

// waitMergeBackpressure 仅在某分区超过 maxParts 硬上限时等待后台 mergeLoop 消化。
// 调用前必须已释放刚提交内存表的 WriteBufferBytes 引用。
func (tbl *Table) waitMergeBackpressure(pids []uint64) error {
	if len(pids) == 0 {
		return nil
	}
	tbl.merge.mu.Lock()
	defer tbl.merge.mu.Unlock()
	for tbl.merge.err == nil && !tbl.merge.closing && tbl.merge.started {
		over := tbl.partitionsOverMax(pids)
		if len(over) == 0 {
			return nil
		}
		for _, pid := range over {
			tbl.merge.pending[pid] = struct{}{}
		}
		tbl.merge.cond.Broadcast()
		tbl.merge.cond.Wait()
	}
	return tbl.merge.err
}

func (tbl *Table) mergeLoop() {
	defer tbl.done.Done()
	tbl.merge.mu.Lock()
	for {
		for (len(tbl.merge.pending) == 0 || tbl.merge.err != nil) && !tbl.merge.closing {
			tbl.merge.cond.Wait()
		}
		if tbl.merge.closing {
			clear(tbl.merge.pending)
			tbl.merge.cond.Broadcast()
			tbl.merge.mu.Unlock()
			return
		}
		var pid uint64
		for k := range tbl.merge.pending {
			pid = k
			delete(tbl.merge.pending, k)
			break
		}
		tbl.merge.running = true
		tbl.merge.mu.Unlock()

		more, err := tbl.mergeOneStep(pid)

		tbl.merge.mu.Lock()
		tbl.merge.running = false
		if err != nil && !errors.Is(err, errMergeCanceled) && tbl.merge.err == nil {
			tbl.merge.err = err
			tbl.fail(err)
		} else if more && !tbl.merge.closing && tbl.merge.err == nil {
			tbl.merge.pending[pid] = struct{}{}
		}
		tbl.merge.cond.Broadcast()
	}
}

// mergeOneStep 对单分区执行一次连续切片合并；返回值 more 为 true 表示合并后值得继续检查该分区。
func (tbl *Table) mergeOneStep(pid uint64) (bool, error) {
	if tbl.merge.cancel.Load() || tbl.err() != nil {
		return false, errMergeCanceled
	}
	selected, cutoff := tbl.pinMergeInputs(pid)
	if len(selected) == 0 {
		return tbl.reclaimArchive(pid)
	}
	defer func() {
		for _, p := range selected {
			p.release()
		}
	}()
	for _, p := range selected {
		tbl.parts.archives.Seal(pid, p.path)
	}
	mergedSeq := selected[0].seq
	activate := tbl.opts.maxParts < mergeTierFanout
	merged, written, err := tbl.mergePartsWithOptions(pid, selected, cutoff, activate, &tbl.merge.cancel)
	if err != nil {
		return false, err
	}
	if merged != nil {
		merged.seq = mergedSeq
	}

	tbl.mergeMu.Lock()
	if tbl.merge.cancel.Load() || tbl.err() != nil {
		tbl.mergeMu.Unlock()
		if merged != nil {
			_ = merged.remove()
		}
		return false, errMergeCanceled
	}
	cur := tbl.view.current.Load()
	liveSet := make(map[*part]bool, len(cur.parts))
	for _, p := range cur.parts {
		liveSet[p] = true
	}
	for _, p := range selected {
		if !liveSet[p] {
			// 并发 Expire 或其他路径已移除输入区：放弃本轮产物并重新选区。
			tbl.mergeMu.Unlock()
			if merged != nil {
				_ = merged.remove()
			}
			return true, nil
		}
	}
	if cur.expireBefore > cutoff && merged != nil && merged.maxTs < cur.expireBefore {
		_ = merged.remove()
		merged, written = nil, 0
	}
	old := make(map[*part]bool, len(selected))
	rec := &manRecord{watermark: tbl.man.currentWatermark()}
	for _, p := range selected {
		old[p] = true
		rec.removes = append(rec.removes, partRef{ID: p.id, Partition: p.pid})
	}
	if merged != nil {
		rec.adds = append(rec.adds, partEntry{Ref: partRef{ID: merged.id, Partition: merged.pid}, Seq: merged.seq})
	}
	if err := tbl.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		out := make([]*part, 0, len(s.parts))
		for _, p := range s.parts {
			if old[p] {
				p.unlinked.Store(true)
			} else {
				out = append(out, p)
			}
		}
		if merged != nil {
			out = append(out, merged)
			sortParts(out)
		}
		s.parts = out
	}); err != nil {
		// MANIFEST 可能已经写入完整替换记录。保留新旧归档，
		// 重开时由 Reconcile 按实际生效的清单回收未引用的文件。
		tbl.mergeMu.Unlock()
		return false, err
	}
	tbl.mergeMu.Unlock()
	for _, p := range selected {
		tbl.parts.archives.Obsolete(partRef{ID: p.id, Partition: pid})
	}
	tbl.addStat(func(s *Stats) {
		for _, p := range selected {
			s.Write.MergeInputRows += p.rows
		}
		if merged != nil {
			s.Write.MergeOutputRows += merged.rows
			s.Write.MergeReencodedRows += merged.rows - merged.rawRows
		}
		s.Merges++
		s.MergeBytes += written
	})
	return true, nil
}

// pinMergeInputs 在视图仍有效时为每个输入加引用。只能复制所选切片，
// 否则合并期间会通过底层数组保留其他分区。过期后仍可读到提交复核为止。
func (tbl *Table) pinMergeInputs(pid uint64) ([]*part, int64) {
	snap := tbl.acquire()
	defer tbl.release(snap)
	lo, _ := slices.BinarySearchFunc(snap.parts, pid, func(p *part, target uint64) int { return cmp.Compare(p.pid, target) })
	hi := lo
	for hi < len(snap.parts) && snap.parts[hi].pid == pid {
		hi++
	}
	selected := pickMergeParts(snap.parts[lo:hi], tbl.opts.maxParts)

	selected = slices.Clone(selected)
	for _, p := range selected {
		p.refs.Add(1)
	}
	return selected, snap.expireBefore
}

// mergeIfNeeded 保留给直接同步触发检查的调用方/测试。
func (tbl *Table) mergeIfNeeded(pid uint64) error {
	for {
		more, err := tbl.mergeOneStep(pid)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
}

// mergeParts 按新到旧顺序把同分区多个 part 流式重写为 1 个新 part；同时间戳保留较新 part 的值。
// 哪怕只有一条高密度序列，也会按有界行组（qvp.MergeGroupRows）流式输出。
func (tbl *Table) mergeParts(pid uint64, parts []*part, cutoff int64) (*part, int64, error) {
	return tbl.mergePartsWithOptions(pid, parts, cutoff, true, nil)
}

func (tbl *Table) mergePartsWithOptions(pid uint64, parts []*part, cutoff int64, activate bool, cancel *atomic.Bool) (*part, int64, error) {
	pool := tbl.parts.compressionPool()
	if pool != nil {
		defer pool.close()
	}
	w := tbl.parts.newMergedWriter(pid, pool, activate)
	defer w.abort()
	if err := mergeRowsCancelable(w, parts, cutoff, cancel); err != nil {
		return nil, 0, err
	}
	if w.rows == 0 && w.g.Rows() == 0 {
		// 合并前过期线已覆盖全部输入：直接在一条 MANIFEST 记录里退休旧 part，不生成空 part。
		return nil, 0, nil
	}
	if err := w.finish(); err != nil {
		return nil, 0, err
	}
	merged, err := w.seal()
	if err != nil {
		return nil, 0, err
	}
	merged.rawRows = w.rawRows
	return merged, w.pos + archiveHeaderSize, nil
}
