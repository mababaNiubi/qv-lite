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
	digest string
}

func readWind(path string) (*fieldSeries, error) {
	s, err := readField(path, "wind_spd")
	if err == nil && (s.digest != windSHA256 || len(s.times) != 50428) {
		return nil, fmt.Errorf("expected the 50,428-point NOAA 41001 2023 input")
	}
	return s, err
}

func readField(path, column string) (*fieldSeries, error) {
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
	valueColumn := slices.Index(header, column)
	if valueColumn < 0 {
		return nil, fmt.Errorf("missing %q column", column)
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
		ts, err := time.Parse("2006-01-02 15:04:05", row[0])
		if err != nil {
			return nil, err
		}
		at := ts.UnixNano()
		if len(out.times) > 0 && at <= out.times[len(out.times)-1] {
			return nil, fmt.Errorf("expected increasing timestamps at %v", ts)
		}
		out.times = append(out.times, at)
		out.values = append(out.values, value)
	}
	if len(out.times) < 4 {
		return nil, fmt.Errorf("need four rows for a short-window query")
	}
	out.digest = fmt.Sprintf("%x", digest.Sum(nil))
	return &out, nil
}

// auditField checks every input timestamp and value after reopening the table.
func auditField(h *handle, r *result) error {
	w := h.w
	wrongTimes, wrongValues := 0, 0
	var maxError float64
	record := func(i int, ts int64, value float64) {
		if i >= w.epochs || ts != w.ts(i) {
			wrongTimes++
			return
		}
		if err := w.validate(value, 0, i); err != nil {
			wrongValues++
			maxError = max(maxError, math.Abs(value-w.value(0, i)))
		}
	}
	lo, hi := w.ts(0), w.ts(w.epochs-1)
	start := clockNS()
	if h.one != nil {
		points, err := h.one.QueryAll("m", w.tags[0], lo, hi, nil)
		r.FieldScanMs = float64(clockNS()-start) / 1e6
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
		r.FieldScanMs = float64(clockNS()-start) / 1e6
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
