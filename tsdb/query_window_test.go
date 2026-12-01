package tsdb

import (
	"testing"

	"github.com/mababaNiubi/variant"
)

func requirePoint(t *testing.T, got, want Point) {
	t.Helper()
	if got.Tms != want.Tms || !got.V.IsEqual(want.V) {
		t.Fatalf("point = {%d %v}, want {%d %v}", got.Tms, got.V, want.Tms, want.V)
	}
}

func TestWindowAggregatorAverageOfFloats(t *testing.T) {
	agg := newWindowAggregator(10, AvgFusion)
	for _, p := range []struct {
		tms int64
		v   float64
	}{{0, 1}, {2, 2}, {4, 3}} {
		if closed, err := agg.absorb(p.tms, variant.NewFloat64(p.v)); closed || err != nil {
			t.Fatalf("absorb(%d) closed=%v err=%v, want an open window", p.tms, closed, err)
		}
	}
	// The average is incremental, so the window reports the mean timestamp too.
	requirePoint(t, agg.result(), Point{Tms: 2, V: variant.NewFloat64(2)})

	closed, err := agg.absorb(10, variant.NewFloat64(4))
	if err != nil || !closed {
		t.Fatalf("absorb(10) closed=%v err=%v, want the window to close", closed, err)
	}
	requirePoint(t, agg.closed, Point{Tms: 2, V: variant.NewFloat64(2)})
	requirePoint(t, agg.result(), Point{Tms: 10, V: variant.NewFloat64(4)})
}

func TestWindowAggregatorBoundary(t *testing.T) {
	agg := newWindowAggregator(10, AvgFusion)
	if closed, _ := agg.absorb(0, variant.NewInt64(1)); closed {
		t.Fatal("first point must open a window, not close one")
	}
	if closed, _ := agg.absorb(9, variant.NewInt64(1)); closed {
		t.Fatal("a point one nanosecond before the window end belongs to the window")
	}
	if closed, _ := agg.absorb(10, variant.NewInt64(1)); !closed {
		t.Fatal("a point exactly one window later must start a new window")
	}
}

func TestWindowAggregatorMinAndMaxTrackFirstExtreme(t *testing.T) {
	min := newWindowAggregator(100, MinFusion)
	max := newWindowAggregator(100, MaxFusion)
	for _, p := range []struct {
		tms int64
		v   int64
	}{{0, 5}, {1, 7}, {2, 3}, {3, 5}} {
		min.absorb(p.tms, variant.NewInt64(p.v))
		max.absorb(p.tms, variant.NewInt64(p.v))
	}
	// The minimum 3 is at t=2; the maximum 7 is at t=1. The later 5 replaces
	// neither, because it is neither smaller than 3 nor larger than 7.
	requirePoint(t, min.result(), Point{Tms: 2, V: variant.NewInt64(3)})
	requirePoint(t, max.result(), Point{Tms: 1, V: variant.NewInt64(7)})
}

func TestWindowAggregatorNonNumericWindowKeepsFirstValue(t *testing.T) {
	for _, fusion := range []uint8{AvgFusion, MinFusion, MaxFusion} {
		agg := newWindowAggregator(100, fusion)
		agg.absorb(0, variant.NewString("open"))
		agg.absorb(1, variant.NewInt64(5))
		requirePoint(t, agg.result(), Point{Tms: 0, V: variant.NewString("open")})

		agg = newWindowAggregator(100, fusion)
		agg.absorb(0, variant.NewInt64(5))
		agg.absorb(1, variant.NewString("ignored"))
		requirePoint(t, agg.result(), Point{Tms: 0, V: variant.NewInt64(5)})
	}
}

func TestWindowAggregatorMixedNumericTypesUseGenericPath(t *testing.T) {
	agg := newWindowAggregator(100, AvgFusion)
	agg.absorb(0, variant.NewInt64(2))
	if _, err := agg.absorb(1, variant.NewFloat64(4)); err != nil {
		t.Fatal(err)
	}
	// The timestamp is an incremental mean as well: 0 + (1-0)/2 = 0.
	requirePoint(t, agg.result(), Point{Tms: 0, V: variant.NewFloat64(3)})
}
