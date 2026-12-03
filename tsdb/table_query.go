package tsdb

import (
	"context"
)

// Query materializes the raw points of one tag in [startTime, endTime]. It
// first makes the writes accepted so far visible, then streams disk blocks and
// the WAL tail through the condition filter, bounded by MaxQueryPoints.
func (s *ssTable) Query(tag string, startTime int64, endTime int64, cond any) ([]Point, error) {
	code, err := s.visibleTag(tag)
	if err != nil {
		return nil, err
	}
	var points pointCollector
	fn, getLimitErr := s.resultLimitFn(func(p Point) bool {
		points.append(p)
		return true
	})
	if err := s.forEachQueryPoint(s.ctx, code, startTime, endTime, compileCond(cond), nil, fn); err != nil {
		return nil, err
	}
	if le := getLimitErr(); le != nil {
		return nil, le
	}
	return points.result(), nil
}

// visibleTag is the preamble every query shares: it makes the writes accepted
// so far visible to readers and resolves the tag. The order matters — the
// visibility barrier runs before the tag lookup, so a tag created by a write
// that is still buffered is already known.
func (s *ssTable) visibleTag(tag string) (tagCode, error) {
	if s.batcher != nil {
		if err := s.batcher.FlushVisible(); err != nil {
			return 0, err
		}
	}
	code, ok := s.tags.load(tag)
	if !ok {
		return 0, ErrorTagNotFound
	}
	return code, nil
}

// resultLimitFn wraps fn with the MaxQueryPoints guard when configured
// (default 0: no wrapping, zero per-point overhead). The wrapped fn counts
// delivered points and aborts early beyond the limit, setting the returned
// error so the caller can distinguish limit-abort from a user stop —
// preventing a huge materialized result from unbounded allocation.
func (s *ssTable) resultLimitFn(fn func(Point) bool) (func(Point) bool, func() error) {
	if s.maxQueryPoints <= 0 {
		return fn, func() error { return nil }
	}
	var limitErr error
	count := int64(0)
	wrapped := func(p Point) bool {
		if !fn(p) {
			return false
		}
		count++
		if count > s.maxQueryPoints {
			limitErr = ErrorQueryResultLimitExceeded
			return false
		}
		return true
	}
	return wrapped, func() error { return limitErr }
}

// QueryIter streams query results for one tag in time order. The returned
// iterator owns the table's query lock and must be closed by the caller.
// opts controls limit/offset; nil means unbounded.
func (s *ssTable) QueryIter(ctx context.Context, tag string, startTime int64, endTime int64, cond any, opts *QueryOptions) (PointIter, error) {
	code, err := s.visibleTag(tag)
	if err != nil {
		return nil, err
	}
	return s.queryIter(ctx, code, startTime, endTime, compileCond(cond), opts), nil
}

// QueryLatest returns the most recent data point for the specified tag.
func (s *ssTable) QueryLatest(tag string) (*Point, error) {
	code, err := s.visibleTag(tag)
	if err != nil {
		return nil, err
	}
	tms, value, ok := s.walFile.GetTagMaxTimestamp(code)
	if !ok {
		return nil, ErrorNoDataForTag
	}
	return &Point{
		Tms: tms,
		V:   value,
	}, nil
}

// QueryWindow queries data for a tag within a time range, aggregating into
// fixed-size windows of windowSize nanoseconds with the fusion mode
// (AvgFusion, MinFusion or MaxFusion). It consumes a single two-phase disk+WAL
// stream, so windows span the flush boundary correctly and the full result is
// never materialized; see windowAggregator for the aggregation itself.
func (s *ssTable) QueryWindow(tag string, startTime int64, endTime int64, windowSize int64, fusion uint8, cond any) ([]Point, error) {
	return s.queryWindow(tag, startTime, endTime, windowSize, fusion, cond, nil)
}

// queryWindow is QueryWindow with limit/offset applied to the emitted windows
// (not to raw points), so a caller that only needs the first N windows does not
// materialize the whole range. Offset skips whole windows; Limit caps the
// returned windows; both count aggregates, never input points.
func (s *ssTable) queryWindow(tag string, startTime int64, endTime int64, windowSize int64, fusion uint8, cond any, opts *QueryOptions) ([]Point, error) {
	code, err := s.visibleTag(tag)
	if err != nil {
		return nil, err
	}
	limit, offset := 0, int64(0)
	if opts != nil {
		limit = opts.Limit
		offset = opts.Offset
	}

	agg := newWindowAggregator(windowSize, fusion)
	points := make([]Point, 0, 64)
	var aggErr, limitErr error
	var skipped int64
	stopped := false
	emit := func(p Point) bool {
		if skipped < offset {
			skipped++
			return true
		}
		if limit > 0 && len(points) >= limit {
			stopped = true
			return false
		}
		points = append(points, p)
		if s.maxQueryPoints > 0 && int64(len(points)) >= s.maxQueryPoints {
			limitErr = ErrorQueryResultLimitExceeded
			return false
		}
		if limit > 0 && len(points) >= limit {
			stopped = true
			return false
		}
		return true
	}
	err = s.forEachQueryPoint(s.ctx, code, startTime, endTime, compileCond(cond), nil, func(p Point) bool {
		if aggErr != nil {
			return false
		}
		closed, err := agg.absorb(p.Tms, p.V)
		if err != nil {
			aggErr = err
			return false
		}
		if closed {
			return emit(agg.closed)
		}
		return true
	})
	if aggErr != nil {
		return points, aggErr
	}
	if limitErr != nil {
		return points, limitErr
	}
	if err != nil {
		return points, err
	}
	// The last window is still open; flush it unless the limit already stopped
	// the walk.
	if agg.open && !stopped {
		emit(agg.result())
	}
	return points, nil
}

// ─── 查询入口 ────────────────────────────────────────────────────────

// queryIter 为单 tag 创建时间有序、条件过滤的点流（QueryIter 使用）。迭代器
// 持有表查询锁直到 Close —— 同时保证并发 flush 不会在查询中途截断段/WAL。
// 调用方必须 Close。配置了 QueryTimeout 时从调用方 ctx 派生 deadline。
func (s *ssTable) queryIter(ctx context.Context, code tagCode, startTime, endTime int64, evalCond ConditionFilter, opts *QueryOptions) PointIter {
	ctx, cancel, release := s.beginQuery(ctx)
	m := &mergePointIter{
		a:        newDiskIter(&s.tableInfo, &s.segments, code, startTime, endTime, ctx),
		b:        s.newWalIter(code, startTime, endTime, ctx),
		evalCond: evalCond,
		ctx:      ctx,
		release:  release,
		cancel:   cancel,
	}
	if opts != nil {
		m.limit = opts.Limit
		m.offset = opts.Offset
	}
	return m
}

// beginQuery derives the query deadline from the table's timeout and takes the
// shared query lock for reading. The order is load-bearing: the timeout
// context exists before the lock is taken, so a query that waits for a
// committing flush still has its deadline measured from here. The caller must
// call release when it is done with the snapshot, and cancel to drop the
// derived context.
func (s *ssTable) beginQuery(ctx context.Context) (context.Context, context.CancelFunc, func()) {
	var cancel context.CancelFunc = func() {}
	if s.queryTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, s.queryTimeout)
	}
	s.locks.query.RLock()
	return ctx, cancel, s.locks.query.RUnlock
}

// newWalIter snapshots the WAL read view and builds the WAL side of the query.
// Both iterators of one query must come from the same snapshot epoch, which is
// why they are constructed back to back under the query lock.
func (s *ssTable) newWalIter(code tagCode, startTime, endTime int64, ctx context.Context) *walPointIter {
	return newWalPointIter(s.walFile.snapshotTagTime(), code, startTime, endTime, ctx)
}

// compileCond 对 nil 条件返回 nil，使 walk 的逐点求值调用被整体跳过
// （CompileCondition(nil) 会返回恒真闭包，仍有点级调用开销）。
func compileCond(cond any) ConditionFilter {
	if cond == nil {
		return nil
	}
	return CompileCondition(cond)
}

// forEachQueryPoint 驱动两相点流（先 disk 后 WAL），持有表查询锁，应用条件
// 过滤、offset/limit，并把每个点送入 fn。这是 Query/QueryAll/QueryWindow 的
// 物化路径：阶段顺序与历史 disk→WAL 结果顺序一致，但全程不物化全量结果。
// QueryTimeout 配置时从 ctx（物化路径为表上下文）派生 deadline。
func (s *ssTable) forEachQueryPoint(ctx context.Context, code tagCode, startTime, endTime int64, evalCond ConditionFilter, opts *QueryOptions, fn func(Point) bool) error {
	// 查询锁 + 双源快照：见文件头「并发与快照语义」。锁先于 cancel 释放，与原
	// 顺序一致。
	ctx, cancel, release := s.beginQuery(ctx)
	defer cancel()
	defer release()
	disk := newDiskIter(&s.tableInfo, &s.segments, code, startTime, endTime, ctx)
	defer disk.close()
	wal := s.newWalIter(code, startTime, endTime, ctx)
	defer wal.close()
	limit := 0
	offset := int64(0)
	if opts != nil {
		limit = opts.Limit
		offset = opts.Offset
	}
	var emitted, skipped int64
	if err := disk.walk(evalCond, limit, offset, &emitted, &skipped, fn); err != nil {
		return err
	}
	if limit > 0 && emitted >= int64(limit) {
		return nil
	}
	return wal.walk(evalCond, limit, offset, &emitted, &skipped, fn)
}
