package engine

import (
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

// 本文件实现基于流式归并扫描的条件查询（QueryWithOptions）、全区间聚合（Aggregate）
// 以及自然时间桶窗口聚合（QueryWindow），避免把全量原始点先装进内存切片。

func isArithmeticAgg(fn AggregateFunc) bool {
	return fn == AggAvg || fn == AggMin || fn == AggMax || fn == AggSum
}

func validAggFunc(fn AggregateFunc) bool {
	return fn <= AggLast
}

func variantFromWord(kind columncodec.Kind, w uint64) variant.Variant {
	switch kind {
	case columncodec.Float64:
		return variant.NewFloat64(math.Float64frombits(w))
	case columncodec.Int64:
		return variant.NewInt64(int64(w))
	case columncodec.Bool:
		return variant.NewBool(w != 0)
	default:
		return variant.NewEmpty()
	}
}

func variantNumberFloat(v variant.Variant) (float64, bool) {
	switch v.Type() {
	case variant.TypeFloat64:
		f, err := v.AsFloat64()
		return f, err == nil
	case variant.TypeInt64:
		i, err := v.AsInt64()
		return float64(i), err == nil
	case variant.TypeUInt64:
		u, err := v.AsUInt64()
		return float64(u), err == nil
	default:
		return 0, false
	}
}

// -----------------------------------------------------------------------------
// 带条件与护栏的流式查询
// -----------------------------------------------------------------------------

func (tbl *Table) queryWordsWithOptions(tag string, start, end int64, opts QueryOptions) ([]wordSample, error) {
	pred, err := compileWordFilter(opts.Filter, tbl.kind)
	if err != nil {
		return nil, err
	}
	var out []wordSample
	skipped := 0
	err = tbl.scanWords(tag, start, end, opts.Ctx, func(ts int64, word uint64) (bool, error) {
		if pred != nil {
			ok, err := pred(word)
			if err != nil || !ok {
				return err == nil, err
			}
		}
		if skipped < opts.Offset {
			skipped++
			return true, nil
		}
		if opts.MaxPoints > 0 && len(out) >= opts.MaxPoints {
			return false, ErrQueryLimitExceeded
		}
		out = append(out, wordSample{Tms: ts, V: word})
		if opts.Limit > 0 && len(out) >= opts.Limit {
			return false, nil
		}
		return true, nil
	})
	return out, err
}

func (tbl *Table) queryPayloadWithOptions(tag string, start, end int64, opts QueryOptions) ([]payloadSample, error) {
	pred, err := compilePayloadFilter(opts.Filter, tbl.kind)
	if err != nil {
		return nil, err
	}
	var out []payloadSample
	skipped := 0
	err = tbl.scanPayload(tag, start, end, opts.Ctx, func(ts int64, text string, schema *tableSchema) (bool, error) {
		if pred != nil {
			ok, err := pred(text, schema)
			if err != nil || !ok {
				return err == nil, err
			}
		}
		if skipped < opts.Offset {
			skipped++
			return true, nil
		}
		if opts.MaxPoints > 0 && len(out) >= opts.MaxPoints {
			return false, ErrQueryLimitExceeded
		}
		out = append(out, payloadSample{Tms: ts, V: text})
		if opts.Limit > 0 && len(out) >= opts.Limit {
			return false, nil
		}
		return true, nil
	})
	return out, err
}

// -----------------------------------------------------------------------------
// 全区间单次扫描聚合
// -----------------------------------------------------------------------------

func (tbl *Table) aggregateTable(tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	var res AggregateResult
	var numCount int64
	var minF, maxF float64
	var minI, maxI int64
	isInt := tbl.kind == columncodec.Int64
	isFloat := tbl.kind == columncodec.Float64

	addPoint := func(ts int64, v variant.Variant, w uint64, hasWord bool) {
		if res.Count == 0 {
			res.First, res.FirstTms = v, ts
		}
		res.Last, res.LastTms = v, ts
		res.Count++
		switch {
		case isFloat && hasWord:
			f := math.Float64frombits(w)
			if math.IsNaN(f) {
				return
			}
			if !res.HasValue {
				res.HasValue = true
				minF, maxF = f, f
				res.Min, res.MinTms = v, ts
				res.Max, res.MaxTms = v, ts
			} else {
				if f < minF {
					minF, res.Min, res.MinTms = f, v, ts
				}
				if f > maxF {
					maxF, res.Max, res.MaxTms = f, v, ts
				}
			}
			res.Sum += f
			numCount++
		case isInt && hasWord:
			x := int64(w)
			if !res.HasValue {
				res.HasValue = true
				minI, maxI = x, x
				res.Min, res.MinTms = v, ts
				res.Max, res.MaxTms = v, ts
			} else {
				if x < minI {
					minI, res.Min, res.MinTms = x, v, ts
				}
				if x > maxI {
					maxI, res.Max, res.MaxTms = x, v, ts
				}
			}
			res.Sum += float64(x)
			numCount++
		case !isInt && !isFloat:
			f, ok := variantNumberFloat(v)
			if !ok || math.IsNaN(f) {
				return
			}
			if !res.HasValue {
				res.HasValue = true
				minF, maxF = f, f
				res.Min, res.MinTms = v, ts
				res.Max, res.MaxTms = v, ts
			} else {
				if f < minF {
					minF, res.Min, res.MinTms = f, v, ts
				}
				if f > maxF {
					maxF, res.Max, res.MaxTms = f, v, ts
				}
			}
			res.Sum += f
			numCount++
		}
	}

	var err error
	if qvp.VariablePayload(tbl.kind) {
		var pred func(string, *tableSchema) (bool, error)
		pred, err = compilePayloadFilter(opts.Filter, tbl.kind)
		if err != nil {
			return AggregateResult{}, false, err
		}
		err = tbl.scanPayload(tag, start, end, opts.Ctx, func(ts int64, text string, schema *tableSchema) (bool, error) {
			if pred != nil {
				ok, err := pred(text, schema)
				if err != nil || !ok {
					return err == nil, err
				}
			}
			if opts.MaxPoints > 0 && res.Count >= int64(opts.MaxPoints) {
				return false, ErrQueryLimitExceeded
			}
			var v variant.Variant
			if tbl.kind == columncodec.String {
				v = variant.NewString(text)
			} else {
				v, err = unpackTableValue(schema, text)
				if err != nil {
					return false, err
				}
			}
			addPoint(ts, v, 0, false)
			return true, nil
		})
	} else {
		var pred func(uint64) (bool, error)
		pred, err = compileWordFilter(opts.Filter, tbl.kind)
		if err != nil {
			return AggregateResult{}, false, err
		}
		err = tbl.scanWords(tag, start, end, opts.Ctx, func(ts int64, word uint64) (bool, error) {
			if pred != nil {
				ok, err := pred(word)
				if err != nil || !ok {
					return err == nil, err
				}
			}
			if opts.MaxPoints > 0 && res.Count >= int64(opts.MaxPoints) {
				return false, ErrQueryLimitExceeded
			}
			addPoint(ts, variantFromWord(tbl.kind, word), word, true)
			return true, nil
		})
	}
	if err != nil || res.Count == 0 {
		return AggregateResult{}, false, err
	}
	if numCount > 0 {
		res.Avg = res.Sum / float64(numCount)
	}
	return res, true, nil
}

// -----------------------------------------------------------------------------
// 自然时间桶窗口聚合（bucket = ts / window * window）
// -----------------------------------------------------------------------------

type bucketAgg struct {
	fn       AggregateFunc
	open     bool
	bucket   int64
	count    int64
	numCount int64
	hasNum   bool
	sum      float64
	minF     float64
	maxF     float64
	minI     int64
	maxI     int64
	isInt    bool
	value    variant.Variant
}

func (b *bucketAgg) start(bucket, ts int64, v variant.Variant, word uint64, kind columncodec.Kind) {
	b.open = true
	b.bucket = bucket
	b.count = 1
	b.numCount = 0
	b.hasNum = false
	b.sum = 0
	b.isInt = kind == columncodec.Int64
	b.value = v
	b.foldNum(v, word, kind)
}

func (b *bucketAgg) foldNum(v variant.Variant, word uint64, kind columncodec.Kind) {
	switch kind {
	case columncodec.Float64:
		f := math.Float64frombits(word)
		if math.IsNaN(f) {
			return
		}
		if !b.hasNum {
			b.hasNum = true
			b.minF, b.maxF = f, f
			if b.fn == AggMin || b.fn == AggMax {
				b.value = v
			}
		} else {
			if f < b.minF {
				b.minF = f
				if b.fn == AggMin {
					b.value = v
				}
			}
			if f > b.maxF {
				b.maxF = f
				if b.fn == AggMax {
					b.value = v
				}
			}
		}
		b.sum += f
		b.numCount++
	case columncodec.Int64:
		x := int64(word)
		if !b.hasNum {
			b.hasNum = true
			b.minI, b.maxI = x, x
			if b.fn == AggMin || b.fn == AggMax {
				b.value = v
			}
		} else {
			if x < b.minI {
				b.minI = x
				if b.fn == AggMin {
					b.value = v
				}
			}
			if x > b.maxI {
				b.maxI = x
				if b.fn == AggMax {
					b.value = v
				}
			}
		}
		b.sum += float64(x)
		b.numCount++
	default:
		f, ok := variantNumberFloat(v)
		if !ok || math.IsNaN(f) {
			return
		}
		if !b.hasNum {
			b.hasNum = true
			b.minF, b.maxF = f, f
			if b.fn == AggMin || b.fn == AggMax {
				b.value = v
			}
		} else {
			if f < b.minF {
				b.minF = f
				if b.fn == AggMin {
					b.value = v
				}
			}
			if f > b.maxF {
				b.maxF = f
				if b.fn == AggMax {
					b.value = v
				}
			}
		}
		b.sum += f
		b.numCount++
	}
}

func (b *bucketAgg) add(v variant.Variant, word uint64, kind columncodec.Kind) {
	b.count++
	switch b.fn {
	case AggFirst, AggCount:
		return
	case AggLast:
		b.value = v
	default:
		b.foldNum(v, word, kind)
	}
}

func (b *bucketAgg) emit() WindowSample {
	var val variant.Variant
	switch b.fn {
	case AggCount:
		val = variant.NewInt64(b.count)
	case AggSum:
		if b.hasNum {
			val = variant.NewFloat64(b.sum)
		} else {
			val = b.value
		}
	case AggAvg:
		if b.numCount > 0 {
			val = variant.NewFloat64(b.sum / float64(b.numCount))
		} else {
			val = b.value
		}
	default:
		val = b.value
	}
	return WindowSample{Tms: b.bucket, Value: val, Count: b.count}
}

func (tbl *Table) queryWindowTable(tag string, start, end, window int64, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	if window <= 0 {
		return nil, ErrInvalidWindowSize
	}
	if !validAggFunc(fn) {
		return nil, fmt.Errorf("%w: unknown aggregate function %d", ErrInvalidCondition, fn)
	}
	if isArithmeticAgg(fn) && (tbl.kind == columncodec.Bool || tbl.kind == columncodec.String || tbl.kind == qvp.Structure) {
		return nil, ErrValueType
	}
	var out []WindowSample
	skipped := 0
	agg := bucketAgg{fn: fn}
	flushBucket := func() (bool, error) {
		if !agg.open {
			return true, nil
		}
		ws := agg.emit()
		agg.open = false
		if skipped < opts.Offset {
			skipped++
			return true, nil
		}
		if opts.MaxPoints > 0 && len(out) >= opts.MaxPoints {
			return false, ErrQueryLimitExceeded
		}
		out = append(out, ws)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			return false, nil
		}
		return true, nil
	}

	feed := func(ts int64, v variant.Variant, word uint64) (bool, error) {
		bucket := (ts / window) * window
		if !agg.open {
			agg.start(bucket, ts, v, word, tbl.kind)
			return true, nil
		}
		if bucket != agg.bucket {
			keep, err := flushBucket()
			if err != nil || !keep {
				return false, err
			}
			agg.start(bucket, ts, v, word, tbl.kind)
			return true, nil
		}
		agg.add(v, word, tbl.kind)
		return true, nil
	}

	var err error
	if qvp.VariablePayload(tbl.kind) {
		var pred func(string, *tableSchema) (bool, error)
		pred, err = compilePayloadFilter(opts.Filter, tbl.kind)
		if err != nil {
			return nil, err
		}
		err = tbl.scanPayload(tag, start, end, opts.Ctx, func(ts int64, text string, schema *tableSchema) (bool, error) {
			if pred != nil {
				ok, err := pred(text, schema)
				if err != nil || !ok {
					return err == nil, err
				}
			}
			var v variant.Variant
			if tbl.kind == columncodec.String {
				v = variant.NewString(text)
			} else {
				v, err = unpackTableValue(schema, text)
				if err != nil {
					return false, err
				}
			}
			return feed(ts, v, 0)
		})
	} else {
		var pred func(uint64) (bool, error)
		pred, err = compileWordFilter(opts.Filter, tbl.kind)
		if err != nil {
			return nil, err
		}
		err = tbl.scanWords(tag, start, end, opts.Ctx, func(ts int64, word uint64) (bool, error) {
			if pred != nil {
				ok, err := pred(word)
				if err != nil || !ok {
					return err == nil, err
				}
			}
			return feed(ts, variantFromWord(tbl.kind, word), word)
		})
	}
	if err != nil {
		return nil, err
	}
	if agg.open && (opts.Limit <= 0 || len(out) < opts.Limit) {
		if _, err := flushBucket(); err != nil {
			return nil, err
		}
	}
	return out, nil
}
