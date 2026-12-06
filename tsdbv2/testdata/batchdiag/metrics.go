package main

import (
	"io/fs"
	"path/filepath"
	"slices"
	"time"
)

type latency struct {
	N, Over5ms          int
	P50ms, P99ms, Maxms float64
}

func distribution(ds []time.Duration) latency {
	if len(ds) == 0 {
		return latency{}
	}
	slices.Sort(ds)
	n := len(ds)
	threshold, _ := slices.BinarySearch(ds, 5*time.Millisecond+1)
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return latency{n, n - threshold, ms(ds[(n-1)/2]), ms(ds[(n*99+99)/100-1]), ms(ds[n-1])}
}

type footprint struct {
	Total, Payload, Index, WAL, Other int64
	Files, DataFiles                  int
}

func files(dir string) (s footprint) {
	check(filepath.WalkDir(dir, func(path string, f fs.DirEntry, e error) error {
		if e != nil || f.IsDir() {
			return e
		}
		info, e := f.Info()
		if e != nil {
			return e
		}
		l := info.Size()
		s.Total += l
		s.Files++
		switch filepath.Ext(path) {
		case ".tsb", ".qvp":
			s.Payload += l
			s.DataFiles++
		case ".idx":
			s.Index += l
		case ".wal":
			s.WAL += l
		default:
			s.Other += l
		}
		return nil
	}))
	return s
}

type result struct {
	FieldScanMs                                     float64           `json:",omitempty"`
	FieldSHA256                                     string            `json:",omitempty"`
	WindCommit                                      *windCommitTiming `json:",omitempty"`
	Engine, Shape, Mode                             string
	Batch, N, Timed, Validated                      int
	PPS, SubmitSec, VisibleSec                      float64
	TailSec, CloseSec, ReopenSec, ReaderOverhangSec float64
	Disk                                            footprint
	RangeArrival, LatestArrival                     latency
	RangeService, LatestService                     latency
	ReopenedRange, ReopenedLatest                   latency
	WalBytes, WalCalls, WalFrames                   uint64
	Error                                           string
}

func check(e error) {
	if e != nil {
		panic(e)
	}
}
