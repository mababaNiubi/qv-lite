package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	v1 "github.com/mababaNiubi/qv-lite/tsdb"
	v2 "github.com/mababaNiubi/qv-lite/tsdbv2"
	"github.com/mababaNiubi/variant"
)

type handle struct {
	batchSize    int
	dir, version string
	w            workload
	one          *v1.DB
	two          *v2.DB
	a            []v1.TagPoint
	b            []v2.Point
}

func clockNS() int64 { return v2.BenchmarkClockNanos() }

// Build the input outside the timed section so both engines receive identical rows.
func makeHandle(dir, version string, w workload, batchSize int) *handle {
	h := &handle{dir: dir, version: version, w: w, batchSize: batchSize}
	n := w.inputs()
	if version == "v1" {
		h.a = make([]v1.TagPoint, n)
	} else {
		h.b = make([]v2.Point, n)
	}
	for i := range n {
		id, ord := i%len(w.tags), i/len(w.tags)
		if w.name == "cluster" {
			id, ord = i/w.epochs, i%w.epochs
		}
		k := ord
		if w.name == "late" && ord%16 == 7 {
			k++
		}
		if w.name == "late" && ord%16 == 8 {
			k--
		}
		if w.name == "dup" {
			k = ord - (ord+1)/16
		}
		value := w.value(id, k)
		if w.field != nil {
			value = w.field.values[k]
		}
		if w.name == "dup" && ord%16 == 14 {
			value += 0.5
		}
		tag := w.tags[id]
		if h.a != nil {
			h.a[i] = v1.TagPoint{Tag: tag, Timestamp: w.ts(k), Value: variant.NewFloat64(value)}
		} else {
			h.b[i] = v2.Point{Tag: tag, Timestamp: w.ts(k), Value: value}
		}
	}
	return h
}
func (h *handle) open() error {
	precision := 2
	var partition time.Duration
	if h.w.field != nil {
		precision = 1
		partition = 31 * 24 * time.Hour
		if configured := os.Getenv("QV_BENCH_WIND_PARTITION"); configured != "" {
			duration, err := time.ParseDuration(configured)
			if err != nil || duration <= 0 {
				return fmt.Errorf("invalid wind partition duration %q", configured)
			}
			partition = duration
		}
	}
	if h.w.exact {
		precision = 0
	}
	if h.version == "v1" {
		db, err := v1.Open(v1.Config{Path: h.dir, MaxQueryPoints: 2_100_000, AsyncFlush: true, SecondaryCompressionName: "zstd"}, context.Background())
		if err != nil {
			return err
		}
		h.one = db
		if !slices.Contains(db.TableNames(), "m") {
			return db.CreateTable(v1.TableInfo{ColumnAttribute: v1.ColumnAttribute{Name: "m", Type: v1.ColumnTypeFloat, FloatPrecision: uint8(precision)}})
		}
	} else {
		db, err := v2.Open(h.dir, v2.Options{Sync: v2.SyncBuffered, FloatPrecision: precision, PartitionInterval: partition})
		if err != nil {
			return err
		}
		h.two = db
	}
	return nil
}
func (h *handle) write(a, b int) error {
	if h.batchSize == 1 {
		if h.one != nil {
			pt := h.a[a]
			ok, err := h.one.Write("m", pt.Tag, pt.Timestamp, pt.Value)
			if err == nil && !ok {
				return fmt.Errorf("not accepted")
			}
			return err
		}
		pt := h.b[a]
		return h.two.Write(pt.Tag, pt.Timestamp, pt.Value)
	}
	if h.one != nil {
		n, err := h.one.WriteBatch("m", h.a[a:b])
		if err != nil {
			return err
		}
		if n != b-a {
			return fmt.Errorf("accepted %d / %d", n, b-a)
		}
		return nil
	}
	return h.two.WriteBatch(h.b[a:b])
}
func (h *handle) close() error {
	if h.one != nil {
		err := h.one.Close()
		h.one = nil
		return err
	}
	err := h.two.Close()
	h.two = nil
	return err
}
func (h *handle) archive() error {
	if h.one != nil {
		return h.one.BenchmarkArchiveTail("m")
	}
	return h.two.Flush()
}

// Return the completion time before external validation so it does not inflate latency.
func (h *handle) window(id, k, count int) (finish int64, err error) {
	w := h.w
	lo, hi := w.ts(k), w.ts(k+count-1)
	validate := func(i int, ts int64, v float64) error {
		if ts != w.ts(k+i) {
			return fmt.Errorf("tag %d returned timestamp %d want %d", id, ts, w.ts(k+i))
		}
		return w.validate(v, id, k+i)
	}
	if h.one != nil {
		rows, err := h.one.QueryAll("m", w.tags[id], lo, hi, nil)
		finish = clockNS()
		if err != nil {
			return finish, err
		}
		if len(rows) != count {
			return finish, fmt.Errorf("V1 %s @ %d got %d want %d", w.tags[id], k, len(rows), count)
		}
		for i, r := range rows {
			v, err := r.V.AsFloat64()
			if err != nil {
				return finish, err
			}
			if err = validate(i, r.Tms, v); err != nil {
				return finish, err
			}
		}
	} else {
		rows, err := h.two.Query(w.tags[id], lo, hi)
		finish = clockNS()
		if err != nil {
			return finish, err
		}
		if len(rows) != count {
			return finish, fmt.Errorf("V2 %s @ %d got %d want %d", w.tags[id], k, len(rows), count)
		}
		for i, r := range rows {
			if err = validate(i, r.Tms, r.V); err != nil {
				return finish, err
			}
		}
	}
	return finish, nil
}
func (h *handle) latest(id, minEpoch int) (finish int64, err error) {
	var ts int64
	var v float64
	w := h.w
	if h.one != nil {
		row, e := h.one.QueryLatest("m", w.tags[id])
		finish = clockNS()
		if e != nil {
			return finish, e
		}
		if row == nil {
			return finish, fmt.Errorf("no V1 latest for %d", id)
		}
		ts = row.Tms
		if v, e = row.V.AsFloat64(); e != nil {
			return finish, e
		}
	} else {
		row, ok, e := h.two.QueryLatest(w.tags[id])
		finish = clockNS()
		if e != nil {
			return finish, e
		}
		if !ok {
			return finish, fmt.Errorf("no V2 latest for %d", id)
		}
		ts, v = row.Tms, row.V
	}
	k := int((ts - epoch0) / w.step)
	if w.field != nil {
		k, _ = slices.BinarySearch(w.field.times, ts)
	}
	if k < minEpoch || k >= w.epochs || w.ts(k) != ts {
		return finish, fmt.Errorf("tag %d latest timestamp %d, min epoch %d", id, ts, minEpoch)
	}
	return finish, w.validate(v, id, k)
}
