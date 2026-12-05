package main

import (
	"crypto/sha256"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"time"

	v2 "github.com/mababaNiubi/qv-lite/tsdbv2"
)

const windSHA256 = "62c937138856b284210be6170ba69a65dce3b7bbdc619d701438e2c519151a07"

// The single flush worker reports these boundaries in commit order.
type windCommitTiming struct {
	Commits                              int
	EncodeSec, AppendOpenSec, PublishSec float64
	start                                int64
}

func (t *windCommitTiming) observe(step v2.CommitStep) error {
	now := clockNS()
	switch step {
	case v2.StepSealed:
		t.Commits++
	case v2.StepPartsWritten:
		t.EncodeSec += float64(now-t.start) / 1e9
	case v2.StepPartsRenamed:
		t.AppendOpenSec += float64(now-t.start) / 1e9
	case v2.StepWALTruncated:
		t.PublishSec += float64(now-t.start) / 1e9
	default:
		return nil
	}
	t.start = now
	return nil
}

type fieldSeries struct {
	times  []int64
	values []float64
}

func readWind(path string) (*fieldSeries, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	digest := sha256.New()
	reader := csv.NewReader(io.TeeReader(f, digest))
	header, err := reader.Read()
	if err != nil {
		return nil, err
	}
	valueColumn := slices.Index(header, "wind_spd")
	if valueColumn < 0 {
		return nil, fmt.Errorf("missing wind_spd column")
	}
	var out fieldSeries
	for {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if row[valueColumn] == "" {
			continue
		}
		value, err := strconv.ParseFloat(row[valueColumn], 64)
		if err != nil {
			return nil, err
		}
		if math.IsNaN(value) {
			continue
		}
		ts, err := time.Parse("2006-01-02 15:04:05", row[0])
		if err != nil {
			return nil, err
		}
		out.times = append(out.times, ts.UnixNano())
		out.values = append(out.values, value)
	}
	if fmt.Sprintf("%x", digest.Sum(nil)) != windSHA256 || len(out.times) != 50428 {
		return nil, fmt.Errorf("expected the 50,428-point NOAA 41001 2023 input")
	}
	return &out, nil
}

// auditField checks every physical input timestamp and the configured decimal rounding.
func auditField(h *handle, r *result) error {
	w := h.w
	wrongTimes, wrongValues := 0, 0
	var maxError float64
	record := func(i int, ts int64, value float64) {
		if i >= w.epochs || ts != w.ts(i) {
			wrongTimes++
			return
		}
		if delta := math.Abs(value - w.value(0, i)); math.IsNaN(delta) || delta > 1e-8 {
			wrongValues++
			maxError = max(maxError, delta)
		}
	}
	lo, hi := w.ts(0), w.ts(w.epochs-1)
	if h.one != nil {
		points, err := h.one.QueryAll("m", w.tags[0], lo, hi, nil)
		if err != nil {
			return err
		}
		r.Validated = len(points)
		for i, p := range points {
			v, err := p.V.AsFloat64()
			if err != nil {
				return err
			}
			record(i, p.Tms, v)
		}
	} else {
		points, err := h.two.Query(w.tags[0], lo, hi)
		if err != nil {
			return err
		}
		r.Validated = len(points)
		for i, p := range points {
			record(i, p.Tms, p.V)
		}
	}
	if wrongTimes != 0 || wrongValues != 0 || r.Validated != w.epochs {
		return fmt.Errorf("values=%d timestamp=%d maxDelta=%.8f rows=%d", wrongValues, wrongTimes, maxError, r.Validated)
	}
	return nil
}
