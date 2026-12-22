package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"time"
)

// Reopen the same files. Sample a four-row window and the latest value for
// 32 tags/windows, then check the complete history of up to eight series.
func readsAfterOpen(h *handle, r *result) (err error) {
	w := h.w
	h.a, h.b = nil, nil
	runtime.GC()
	start := time.Now()
	if err = h.open(); err != nil {
		return err
	}
	r.ReopenSec = time.Since(start).Seconds()
	defer func() {
		if closeErr := h.close(); err == nil {
			err = closeErr
		}
	}()
	if w.field != nil {
		r.FieldSHA256 = w.field.digest
		if err := auditField(h, r); err != nil || w.name != "field" {
			return err
		}
	}
	var ranges, latest []time.Duration
	for i := range 32 {
		hash := mix(uint64(100003 + i))
		id := int(hash % uint64(len(w.tags)))
		k := int(hash / uint64(len(w.tags)) % uint64(w.epochs-3))
		begin := clockNS()
		end, err := h.window(id, k, 4)
		if err != nil {
			return err
		}
		ranges = append(ranges, time.Duration(end-begin))
		begin = clockNS()
		end, err = h.latest(id, w.epochs-1)
		if err != nil {
			return err
		}
		latest = append(latest, time.Duration(end-begin))
	}
	r.ReopenedRange, r.ReopenedLatest = distribution(ranges), distribution(latest)
	if w.field != nil {
		return nil // every row was already checked by auditField
	}
	checked := map[int]bool{}
	for n := 0; len(checked) < min(len(w.tags), 8); n++ {
		id := int(mix(uint64(200003+n)) % uint64(len(w.tags)))
		if checked[id] {
			continue
		}
		checked[id] = true
		for start := 0; start < w.epochs; start += 8192 {
			count := min(8192, w.epochs-start)
			if _, err := h.window(id, start, count); err != nil {
				return err
			}
			r.Validated += count
		}
	}
	return nil
}

func main() {
	if len(os.Args) != 6 {
		panic("usage: research-harness ENGINE SHAPE MODE EMPTY_DIRECTORY BATCH")
	}
	version, shape, mode, dir := os.Args[1], os.Args[2], os.Args[3], os.Args[4]
	if version != "v1" && version != "v2" {
		panic("unknown engine " + version)
	}
	width, err := strconv.Atoi(os.Args[5])
	check(err)
	if width < 0 {
		panic("batch size must be nonnegative")
	}
	w := dataset(shape)
	h := makeHandle(dir, version, w, width)
	check(h.open())
	runtime.GC()
	result := result{Engine: version, Shape: shape, Mode: mode, Batch: width, N: w.inputs(), Timed: w.inputs()}
	switch mode {
	case "capacity", "writers4":
		capacity(h, &result)
	case "mixed":
		mixed(h, &result)
	default:
		panic("unknown measurement mode " + mode)
	}
	result.Disk = files(dir)
	if err := readsAfterOpen(h, &result); err != nil {
		result.Error = err.Error()
	}
	bytes, err := json.Marshal(result)
	check(err)
	fmt.Println(string(bytes))
}
