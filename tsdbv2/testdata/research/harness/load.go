package main

import (
	"os"
	"runtime"
	"sync"
	"time"
)

// A zero width exercises repeating, irregular client batches.
func (h *handle) batchLen(n int) int {
	if h.batchSize > 0 {
		return h.batchSize
	}
	v := [...]int{3, 17, 65, 257, 513, 2049, 8193, 16387}
	return v[n%len(v)]
}
func feed(h *handle, start, end int) {
	for j, n := start, 0; j < end; n++ {
		e := min(j+h.batchLen(n), end)
		check(h.write(j, e))
		j = e
	}
}
func capacity(h *handle, r *result) {
	if h.two != nil && h.w.field != nil && os.Getenv("QV_BENCH_WIND_COMMIT_TIMING") == "1" {
		r.WindCommit = &windCommitTiming{}
		h.two.CommitHook = r.WindCommit.observe
	}
	start := clockNS()
	if r.Mode == "writers4" {
		var wg sync.WaitGroup
		for t := range 4 {
			wg.Add(1)
			go func() { defer wg.Done(); feed(h, t*r.N/4, (t+1)*r.N/4) }()
		}
		wg.Wait()
	} else {
		feed(h, 0, r.N)
	}
	returned := clockNS()
	r.SubmitSec = float64(returned-start) / 1e9
	check(h.archive())
	archived := clockNS()
	r.TailSec = float64(archived-returned) / 1e9
	if h.two != nil {
		r.WalBytes, r.WalCalls, r.WalFrames = h.two.BenchmarkWALCounts()
	} else {
		r.WalBytes, r.WalCalls = h.one.BenchmarkWALCounts()
	}
	check(h.close())
	end := clockNS()
	r.CloseSec = float64(end-archived) / 1e9
	r.PPS = float64(r.N) * 1e9 / float64(end-start)
}
func mixed(h *handle, r *result) {
	w := h.w
	seed := w.seedEpochs * len(w.tags)
	feed(h, 0, seed)
	_, err := h.latest(len(w.tags)-1, w.seedEpochs-1)
	check(err)
	runtime.GC()
	r.Timed = r.N - seed
	samples := max(1, r.Timed*w.qps/w.pps)
	var arrival, service [2][]time.Duration
	var errs [2]error
	for k := range 2 {
		arrival[k] = make([]time.Duration, 0, samples)
		service[k] = make([]time.Duration, 0, samples)
	}
	start := clockNS() + int64(5*time.Millisecond)
	var readers sync.WaitGroup
	for kind := range 2 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for i := range samples {
				v := mix(uint64(i + 1))
				id := int(v % uint64(len(w.tags)))
				k := int((v / uint64(len(w.tags))) % uint64(w.seedEpochs-3))
				due := start + int64(time.Duration(i)*time.Second/time.Duration(w.qps))
				time.Sleep(time.Duration(due - clockNS()))
				begin := clockNS()
				var end int64
				var err error
				if kind == 0 {
					end, err = h.window(id, k, 4)
				} else {
					end, err = h.latest(id, w.seedEpochs-1)
				}
				if err != nil {
					errs[kind] = err
					return
				}
				arrival[kind] = append(arrival[kind], time.Duration(end-due))
				service[kind] = append(service[kind], time.Duration(end-begin))
			}
		}()
	}
	for i, bn := seed, 0; i < r.N; bn++ {
		due := start + int64(time.Duration(i-seed)*time.Second/time.Duration(w.pps))
		time.Sleep(time.Duration(due - clockNS()))
		end := min(i+h.batchLen(bn), r.N)
		check(h.write(i, end))
		i = end
	}
	r.SubmitSec = time.Duration(clockNS() - start).Seconds()
	_, err = h.latest(len(w.tags)-1, w.epochs-1)
	check(err)
	visible := clockNS()
	r.VisibleSec = time.Duration(visible - start).Seconds()
	r.PPS = float64(r.Timed) / r.VisibleSec
	readers.Wait()
	check(errs[0])
	check(errs[1])
	r.ReaderOverhangSec = time.Duration(clockNS() - visible).Seconds()
	r.RangeArrival, r.LatestArrival = distribution(arrival[0]), distribution(arrival[1])
	r.RangeService, r.LatestService = distribution(service[0]), distribution(service[1])
	closing := time.Now()
	check(h.close())
	r.CloseSec = time.Since(closing).Seconds()
}
