package tsdb

import (
	"context"

	"github.com/mababaNiubi/variant"
)

// Query materializes the raw points of one tag in [startTime, endTime]. It
// first makes the writes accepted so far visible, then streams disk blocks and
// the WAL tail through the condition filter, bounded by MaxQueryPoints.
func (s *ssTable) Query(tag string, startTime int64, endTime int64, cond any) ([]Point, error) {
	if s.batcher != nil {
		if err := s.batcher.FlushVisible(); err != nil {
			return nil, err
		}
	}
	code, ok := s.tags.load(tag)
	if !ok {
		return nil, ErrorTagNotFound
	}
	var points pointCollector
	fn, getLimitErr := s.resultLimitFn(func(p Point) bool {
		points.append(p)
		return true
	})
	err := s.forEachQueryPoint(s.ctx, code, startTime, endTime, compileCond(cond), nil, fn)
	if err != nil {
		return nil, err
	}
	if le := getLimitErr(); le != nil {
		return nil, le
	}
	return points.result(), nil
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
	if s.batcher != nil {
		if err := s.batcher.FlushVisible(); err != nil {
			return nil, err
		}
	}
	code, ok := s.tags.load(tag)
	if !ok {
		return nil, ErrorTagNotFound
	}
	return s.queryIter(ctx, code, startTime, endTime, compileCond(cond), opts), nil
}

// QueryLatest returns the most recent data point for the specified tag.
func (s *ssTable) QueryLatest(tag string) (*Point, error) {
	if s.batcher != nil {
		if err := s.batcher.FlushVisible(); err != nil {
			return nil, err
		}
	}
	code, ok := s.tags.load(tag)
	if !ok {
		return nil, ErrorTagNotFound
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

// isNumericType checks whether a variant's runtime type supports arithmetic aggregation.
func isNumericType(v variant.Variant) bool {
	switch v.Type() {
	case variant.TypeInt64, variant.TypeUInt64, variant.TypeFloat64:
		return true
	default:
		return false
	}
}

// QueryWindow queries data for a tag within a time range, aggregating within fixed-size windows.
// windowSize is the aggregation window in nanoseconds. fusion controls aggregation: 0=avg, 1=min, 2=max.
// It consumes a single two-phase disk+WAL stream, so windows span the flush
// boundary correctly and no full result set is ever materialized.
func (s *ssTable) QueryWindow(tag string, startTime int64, endTime int64, windowSize int64, fusion uint8, cond any) ([]Point, error) {
	if s.batcher != nil {
		if err := s.batcher.FlushVisible(); err != nil {
			return nil, err
		}
	}
	code, ok := s.tags.load(tag)
	if !ok {
		return nil, ErrorTagNotFound
	}
	var interval = windowSize

	targetValue := variant.NewEmpty()
	var targetTms, varCount, lastTms int64
	var windowNumeric bool
	var windowType variant.Type
	// resetWindow begins a new aggregation window at the given point.
	resetWindow := func(tms int64, v variant.Variant) {
		lastTms = tms
		targetTms = tms
		targetValue = v
		varCount = 1
		windowNumeric = isNumericType(v)
		windowType = v.Type()
	}

	points := make([]Point, 0, 64)
	var aggErr error
	var limitErr error
	initialized := false
	err := s.forEachQueryPoint(s.ctx, code, startTime, endTime, compileCond(cond), nil, func(p Point) bool {
		if aggErr != nil {
			return false
		}
		tms, v := p.Tms, p.V
		if !initialized {
			resetWindow(tms, v)
			initialized = true
			return true
		}
		if tms-lastTms >= interval {
			points = append(points, Point{Tms: targetTms, V: targetValue})
			if s.maxQueryPoints > 0 && int64(len(points)) >= s.maxQueryPoints {
				limitErr = ErrorQueryResultLimitExceeded
				return false
			}
			resetWindow(tms, v)
			return true
		}
		// If the window started with a non-numeric value, skip all aggregation
		// and keep the first value. Otherwise only aggregate numeric values.
		if !windowNumeric || !isNumericType(v) {
			return true
		}
		switch fusion {
		case MinFusion:
			if targetValue.Comparable(v) {
				targetValue = v
				targetTms = tms
			}
		case MaxFusion:
			if !targetValue.Comparable(v) {
				targetValue = v
				targetTms = tms
			}
		default:
			varCount++
			targetTms = targetTms + (tms-targetTms)/varCount
			// Numeric fast path: for a uniform Int64/Float64 window, mirror the
			// generic Reduce/Divide/Increase exactly (same IEEE/int64
			// operations, same wrap-on-overflow semantics) without the per-point
			// variant machinery. Mixed-type or UInt64 windows keep the generic
			// path.
			if v.Type() == windowType && (windowType == variant.TypeInt64 || windowType == variant.TypeFloat64) {
				if windowType == variant.TypeInt64 {
					ti, _ := targetValue.AsInt64()
					vi, _ := v.AsInt64()
					targetValue = variant.NewInt64(ti + (vi-ti)/varCount)
				} else {
					tf, _ := targetValue.AsFloat64()
					vf, _ := v.AsFloat64()
					targetValue = variant.NewFloat64(tf + (vf-tf)/float64(varCount))
				}
				return true
			}
			reduceVariant, err := v.Reduce(targetValue)
			if err != nil {
				aggErr = err
				return false
			}
			divideValue, err := reduceVariant.Divide(variant.NewInt64(varCount))
			if err != nil {
				aggErr = err
				return false
			}
			targetValue, err = targetValue.Increase(divideValue)
			if err != nil {
				aggErr = err
				return false
			}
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
	if initialized {
		if s.maxQueryPoints > 0 && int64(len(points)) >= s.maxQueryPoints {
			return points, ErrorQueryResultLimitExceeded
		}
		points = append(points, Point{
			Tms: targetTms,
			V:   targetValue,
		})
	}
	return points, nil
}

// ─── 查询入口 ────────────────────────────────────────────────────────

// queryIter 为单 tag 创建时间有序、条件过滤的点流（QueryIter 使用）。迭代器
// 持有表查询锁直到 Close —— 同时保证并发 flush 不会在查询中途截断段/WAL。
// 调用方必须 Close。配置了 QueryTimeout 时从调用方 ctx 派生 deadline。
func (s *ssTable) queryIter(ctx context.Context, code tagCode, startTime, endTime int64, evalCond ConditionFilter, opts *QueryOptions) PointIter {
	var cancel context.CancelFunc
	if s.queryTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, s.queryTimeout)
	}
	s.locks.query.RLock()
	disk := newDiskIter(s, code, startTime, endTime, ctx)
	m := &mergePointIter{
		a:        disk,
		b:        newWalPointIter(s.walFile.snapshotTagTime(), code, startTime, endTime, ctx),
		evalCond: evalCond,
		ctx:      ctx,
		release:  s.locks.query.RUnlock,
		cancel:   cancel,
	}
	if opts != nil {
		m.limit = opts.Limit
		m.offset = opts.Offset
	}
	return m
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
	if s.queryTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.queryTimeout)
		defer cancel()
	}
	// 查询锁 + 双源快照：见文件头「并发与快照语义」。
	s.locks.query.RLock()
	defer s.locks.query.RUnlock()
	disk := newDiskIter(s, code, startTime, endTime, ctx)
	defer disk.close()
	wal := newWalPointIter(s.walFile.snapshotTagTime(), code, startTime, endTime, ctx)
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
