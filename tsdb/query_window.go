package tsdb

import "github.com/mababaNiubi/variant"

// isNumericType checks whether a variant's runtime type supports arithmetic aggregation.
func isNumericType(v variant.Variant) bool {
	switch v.Type() {
	case variant.TypeInt64, variant.TypeUInt64, variant.TypeFloat64:
		return true
	default:
		return false
	}
}

// windowAggregator folds a time-ordered stream of one tag into fixed-size
// windows and keeps one aggregate per window: the running average, the minimum
// or the maximum. It is a pure state machine with no I/O: the caller feeds it
// points in time order and collects a finished window whenever absorb reports
// that the next one began.
//
// A window that starts with a non-numeric value keeps that value and ignores
// everything else, so a mixed stream never fails on a non-numeric value.
type windowAggregator struct {
	interval int64 // window length in nanoseconds
	fusion   uint8 // AvgFusion, MinFusion or MaxFusion

	// open is true once the first point has been absorbed.
	open    bool
	value   variant.Variant // running aggregate of the window being built
	tms     int64           // timestamp reported for that window
	count   int64           // values folded into a running average
	lastTms int64           // timestamp of the last point absorbed
	numeric bool            // the window started with a numeric value
	kind    variant.Type    // type of the value the window started with

	// closed is the aggregate of the window that the last absorb finished.
	closed Point
}

// newWindowAggregator returns an aggregator for windows of windowSize
// nanoseconds.
func newWindowAggregator(windowSize int64, fusion uint8) *windowAggregator {
	return &windowAggregator{interval: windowSize, fusion: fusion}
}

// absorb folds one point in. It returns true when the point lies beyond the
// current window: the previous window is then complete and available as
// closed, and the point starts the next one. An error means the running
// average of the current window is undefined; the caller should stop.
func (a *windowAggregator) absorb(tms int64, v variant.Variant) (bool, error) {
	if !a.open {
		a.reset(tms, v)
		return false, nil
	}
	if tms-a.lastTms >= a.interval {
		a.closed = Point{Tms: a.tms, V: a.value}
		a.reset(tms, v)
		return true, nil
	}
	if !a.numeric || !isNumericType(v) {
		return false, nil
	}
	switch a.fusion {
	case MinFusion:
		if a.value.Comparable(v) {
			a.value = v
			a.tms = tms
		}
	case MaxFusion:
		if !a.value.Comparable(v) {
			a.value = v
			a.tms = tms
		}
	default:
		a.count++
		a.tms = a.tms + (tms-a.tms)/a.count
		// Numeric fast path: for a uniform Int64/Float64 window, mirror the
		// generic Reduce/Divide/Increase exactly (same IEEE/int64 operations,
		// same wrap-on-overflow semantics) without the per-point variant
		// machinery. Mixed-type or UInt64 windows keep the generic path.
		if v.Type() == a.kind && (a.kind == variant.TypeInt64 || a.kind == variant.TypeFloat64) {
			if a.kind == variant.TypeInt64 {
				ti, _ := a.value.AsInt64()
				vi, _ := v.AsInt64()
				a.value = variant.NewInt64(ti + (vi-ti)/a.count)
			} else {
				tf, _ := a.value.AsFloat64()
				vf, _ := v.AsFloat64()
				a.value = variant.NewFloat64(tf + (vf-tf)/float64(a.count))
			}
			return false, nil
		}
		reduceVariant, err := v.Reduce(a.value)
		if err != nil {
			return false, err
		}
		divideValue, err := reduceVariant.Divide(variant.NewInt64(a.count))
		if err != nil {
			return false, err
		}
		a.value, err = a.value.Increase(divideValue)
		if err != nil {
			return false, err
		}
	}
	return false, nil
}

// result is the aggregate of the window being built. It is meaningful only
// once a point has been absorbed.
func (a *windowAggregator) result() Point {
	return Point{Tms: a.tms, V: a.value}
}

// reset begins a new window at the given point.
func (a *windowAggregator) reset(tms int64, v variant.Variant) {
	a.open = true
	a.lastTms = tms
	a.tms = tms
	a.value = v
	a.count = 1
	a.numeric = isNumericType(v)
	a.kind = v.Type()
}
