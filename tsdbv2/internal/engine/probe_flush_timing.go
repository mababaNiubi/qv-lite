package engine

import "sync"

// flushTiming 记录刷盘流水线耗时（供性能诊断测试读取）：每次封表仅写一次，开销极低。
// 同时保留最近 64 次队列等待与提交区间，方便与慢查询时间窗口对齐排查。
type flushTiming struct {
	mu         sync.Mutex
	sealCalls  int
	sealWait   tally // 写线程在 sealLocked 中等待刷盘队列空位的耗时
	queueWait  tally // 已封存内存表在 flush.queue 中排队等待刷盘的耗时
	commit     tally // 单次刷盘提交总耗时（从编码到 WAL 回收上报）
	sort       tally // 单次提交中乱序序列排序/归并耗时
	waits      ring  // 最近 64 次封表阻塞等待区间
	commits    ring  // 最近 64 次提交执行区间
	commitsAll int
}

type tally struct {
	n     int
	total int64 // ns
	max   int64 // ns
}

func (t *tally) add(d int64) {
	t.n++
	t.total += d
	t.max = max(t.max, d)
}

// span 表示单调时钟上的一个时间区间（起点与持续时长均为纳秒）。
type span struct{ start, dur int64 }

// ring 保存最近 64 个区间样本。
type ring struct {
	a [64]span
	i int
	n int
}

func (r *ring) add(start, dur int64) {
	r.a[r.i%len(r.a)] = span{start, dur}
	r.i++
	r.n++
}

func (r *ring) spans() []span {
	out := make([]span, 0, min(r.i, len(r.a)))
	for k := r.i - min(r.i, len(r.a)); k < r.i; k++ {
		out = append(out, r.a[k%len(r.a)])
	}
	return out
}

func (f *flushTiming) sealed(start int64, blocked bool) {
	f.mu.Lock()
	f.sealCalls++
	if blocked {
		d := monotonicNanos() - start
		f.sealWait.add(d)
		f.waits.add(start, d)
	}
	f.mu.Unlock()
}

// flushed 记录一张在 sealedAt 封存、于 start 开始刷盘提交的内存表耗时。
func (f *flushTiming) flushed(sealedAt, start int64, sortNanos int64) {
	d := monotonicNanos() - start
	f.mu.Lock()
	f.queueWait.add(start - sealedAt)
	f.commit.add(d)
	f.sort.add(sortNanos)
	f.commits.add(start, d)
	f.commitsAll++
	f.mu.Unlock()
}
