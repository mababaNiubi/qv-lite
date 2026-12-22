package tsdbv2

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

var requestTrace []queryCost

func saveProbe(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
}

func startWriteProbe(o *Options) int {
	read := func(key string) int {
		n, err := strconv.Atoi(os.Getenv(key))
		if err != nil || n < 1 {
			panic(fmt.Sprintf("invalid %s", key))
		}
		return n
	}
	o.MaxParts = read("QV_COST_PARTS")
	mergeProbe = &mergeLedger{Phase: "online", previous: make(map[partRef]bool)}
	return read("QV_COST_SEAL")
}

func saveWriteProbe(t *testing.T, job string, r clockStudy) {
	n := 0
	for _, e := range mergeProbe.Events {
		if e.Phase == "online" {
			n++
		}
		if e.InputRows != e.OutputRows {
			t.Fatal("unexpected row loss in unique field source", e)
		}
	}
	if int(r.Steady.Merges) != n {
		t.Fatal("missing online merge", n, r.Steady)
	}
	saveProbe(t, filepath.Join(job, "write-cost.json"), struct {
		Study  clockStudy
		Events []mergeEvent
	}{r, mergeProbe.Events})
}

type memoryCosts struct {
	Frames, Runs, Rows        int
	FrameNS, TargetNS         []int64
	FrameCycles, TargetCycles []uint64
}

// Same compressed frames and target runs the actual API touched. Charge one
// clock pair per complete workload, reuse decoder scratch, exclude I/O and CRC.
func replayCosts(t *testing.T, root string, opts Options, w *workset) memoryCosts {
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	var raw []byte
	var scratch scratchRows
	m := memoryCosts{Frames: len(w.frames), Runs: len(w.runs)}
	for _, r := range w.runs {
		m.Rows += r.run.rows
	}
	frames := func() {
		for _, f := range w.frames {
			if f.codec == codecZstd {
				raw, err = db.parts.decoder.DecodeAll(f.data, raw[:0])
				if err != nil {
					t.Fatal(err)
				}
			} else {
				raw = append(raw[:0], f.data...)
			}
		}
	}
	target := func() {
		for _, r := range w.runs {
			if err := scratch.decodePartRun(r.base, r.run); err != nil {
				t.Fatal(err)
			}
		}
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	frames()
	target()
	measure := func(f func(), ns *[]int64, cycles *[]uint64) {
		c, start := threadCycles(), monotonicNanos()
		f()
		*ns = append(*ns, monotonicNanos()-start)
		*cycles = append(*cycles, threadCycles()-c)
	}
	for i := range 7 {
		if i%2 == 0 {
			measure(frames, &m.FrameNS, &m.FrameCycles)
			measure(target, &m.TargetNS, &m.TargetCycles)
		} else {
			measure(target, &m.TargetNS, &m.TargetCycles)
			measure(frames, &m.FrameNS, &m.FrameCycles)
		}
	}
	return m
}

type queryRound struct {
	Traced, Control clockReads
	Samples         []queryCost
}

type queryEvidence struct {
	Rounds []queryRound
	Replay memoryCosts
}

func TestFieldQueryCosts(t *testing.T) {
	root := os.Getenv("QV_COST_DB")
	if root == "" {
		t.Skip("frame_cost/run_probe.py")
	}
	d := panelData(t, os.Getenv("QV_CLOCK_INPUT"))
	family := os.Getenv("QV_COST_FAMILY")
	n := 256
	if family == "latest" {
		n = 1000
		if len(d.tags) < n {
			t.Fatal("not enough distinct series")
		}
	}
	out := make(map[string]*queryEvidence)
	// Equal traces in reverse order on alternate rounds. Each call reopens
	// the DB with an empty engine cache and empty latest-result cache.
	options := func(mode string) Options {
		o := Options{PartitionInterval: 31 * 24 * time.Hour, FlushInterval: -1, Sync: Synced}
		if mode == "off" {
			o.FrameCacheBytes = -1
		}
		return o
	}
	for round := range 5 {
		modes := []string{"default", "off"}
		if round%2 == 1 {
			modes[0], modes[1] = modes[1], modes[0]
		}
		for _, mode := range modes {
			opts := options(mode)
			r := queryRound{}
			traced := func() {
				requestTrace = make([]queryCost, n)
				r.Traced = readClockWorkload(t, root, opts, d, family)
				r.Samples = requestTrace
				requestTrace = nil
			}
			plain := func() { r.Control = readClockWorkload(t, root, opts, d, family) }
			if round%2 == 0 {
				plain()
				traced()
			} else {
				traced()
				plain()
			}
			if out[mode] == nil {
				out[mode] = &queryEvidence{}
			}
			out[mode].Rounds = append(out[mode].Rounds, r)
		}
	}
	for _, mode := range []string{"default", "off"} {
		w := new(workset)
		capture = w
		readClockWorkload(t, root, options(mode), d, family)
		capture = nil
		out[mode].Replay = replayCosts(t, root, options(mode), w)
	}
	gaps := make([]int64, 1001)
	for i := range gaps {
		start := monotonicNanos()
		gaps[i] = monotonicNanos() - start
	}
	saveProbe(t, os.Getenv("QV_COST_RESULT"), struct {
		Queries      map[string]*queryEvidence
		EmptyClockNS []int64
	}{out, gaps})
}
