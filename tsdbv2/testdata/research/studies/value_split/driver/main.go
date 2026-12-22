package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	v2 "github.com/mababaNiubi/qv-lite/tsdbv2"
)

type observation struct {
	Event string
	Disk  disk
}
type queueSample struct {
	Step, Pending, Sealed int
	AtMS, DelayMS         float64
	Commits               int
}
type result struct {
	Arm, Data, Mode                                                                   string
	Batch, N, Timed, Checked                                                          int
	PPS, CyclesPerPoint, WriteBytesPerPoint, SubmitMS, DrainMS, ScanMS                float64
	WindowExpanded                                                                    int64
	Disk                                                                              disk
	ClosedFiles                                                                       []diskFile
	Events                                                                            []observation
	Queue                                                                             []queueSample
	Window, Latest, FirstLatest, LiveWindow, LiveLatest, ServiceWindow, ServiceLatest latency
	Stats                                                                             v2.Stats
	Choices                                                                           v2.ResearchChoices
	Layout                                                                            v2.ResearchLayout
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func count(n, batch int) int {
	if batch > 0 {
		return batch
	}
	widths := [...]int{3, 17, 65, 257, 513, 2049, 8193, 16387}
	return widths[n%len(widths)]
}
func feed(db *v2.DB, d *dataset, batch, lo, hi int) {
	for call := 0; lo < hi; call++ {
		end := min(hi, lo+count(call, batch))
		if end-lo == 1 {
			p := d.points[lo]
			check(db.Write(p.Tag, p.Timestamp, p.Value))
		} else {
			check(db.WriteBatch(d.points[lo:end]))
		}
		lo = end
	}
}
func main() {
	if len(os.Args) != 6 {
		panic("ARM DATA MODE BATCH DIR")
	}
	arm, name, mode, root := os.Args[1], os.Args[2], os.Args[3], os.Args[5]
	batch, err := strconv.Atoi(os.Args[4])
	check(err)
	d := loadData(name)
	if mode == "soak" {
		r := soak(root, arm, batch, d)
		out, err := json.Marshal(&r)
		check(err)
		fmt.Println(string(out))
		return
	}
	o := v2.Options{Sync: v2.SyncBuffered, PartitionInterval: 31 * 24 * time.Hour, FlushInterval: -1}
	audit := mode == "audit" || mode == "pin" || mode == "live-audit"
	cold := mode == "merge" || mode == "audit" || mode == "pin"
	live := mode == "live" || mode == "live-audit"
	if cold {
		o.MaxParts = 2
		o.PartitionInterval = 10 * 365 * 24 * time.Hour
		o.MemtableBytes = 128 << 20
	}
	if live {
		o.Sync = v2.Synced
		o.MemtableBytes = 2 << 20
		o.MaxParts = 4
	}
	db, err := v2.Open(root, o)
	check(err)
	r := result{Arm: arm, Data: name, Mode: mode, Batch: batch, N: len(d.points), Timed: len(d.points)}
	var mu sync.Mutex
	mark := func(event string) {
		if !audit {
			return
		}
		mu.Lock()
		r.Events = append(r.Events, observation{event, footprint(root)})
		mu.Unlock()
	}
	if audit {
		db.ResearchConfigure(arm, mark)
		db.CommitHook = func(step v2.CommitStep) error { mark(fmt.Sprintf("commit%d", step)); return nil }
	} else {
		db.ResearchConfigure(arm, nil)
	}
	if live {
		feed(db, d, batch, 0, 32*len(d.tags))
		check(db.Flush())
		r.Timed -= 32 * len(d.tags)
	}
	runtime.GC()
	beforeCPU, beforeIO := cycles(), processWrites()
	start := time.Now()
	switch {
	case live:
		liveRun(db, d, &r, mark)
	case mode == "writers4":
		var writers sync.WaitGroup
		for j := range 4 {
			writers.Add(1)
			go func() { defer writers.Done(); feed(db, d, batch, len(d.points)*j/4, len(d.points)*(j+1)/4) }()
		}
		writers.Wait()
	case cold:
		var release func()
		for j := range 7 {
			lo, hi := len(d.points)*j/7, len(d.points)*(j+1)/7
			feed(db, d, batch, lo, hi)
			check(db.ResearchBarrier())
			mark("visible")
			check(db.Flush())
			mark("checkpoint")
			if mode == "pin" && j == 1 {
				release = db.ResearchPin()
			}
		}
		if release != nil {
			mark("pinHeld")
			release()
			mark("pinReleased")
		}
	default:
		feed(db, d, batch, 0, len(d.points))
	}
	submitted := time.Now()
	check(db.Flush())
	r.Stats = db.Stats()
	r.Choices = db.ResearchChoices()
	check(db.Close())
	end := time.Now()
	r.PPS = float64(r.Timed) / end.Sub(start).Seconds()
	r.CyclesPerPoint = float64(cycles()-beforeCPU) / float64(r.Timed)
	r.WriteBytesPerPoint = float64(processWrites()-beforeIO) / float64(r.Timed)
	r.SubmitMS = float64(submitted.Sub(start)) / 1e6
	r.DrainMS = float64(end.Sub(submitted)) / 1e6
	r.Disk = footprint(root)
	if audit {
		r.ClosedFiles = inventory(root)
	}
	mark("closed")
	db, err = v2.Open(root, o)
	check(err)
	verify(db, d, &r)
	check(db.Close())
	if r.Stats.DamagedParts != 0 {
		panic("damaged extent")
	}
	out, err := json.Marshal(&r)
	check(err)
	fmt.Println(string(out))
}

func liveRun(db *v2.DB, d *dataset, r *result, mark func(string)) {
	const target = 450000
	const qps = 240
	seed := len(d.tags) * 32
	timed := len(d.points) - seed
	samples := timed * qps / target
	start := time.Now().Add(4 * time.Millisecond)
	var wg sync.WaitGroup
	var arrival, service [2][]time.Duration
	for kind := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range samples {
				due := start.Add(time.Duration(i) * time.Second / qps)
				time.Sleep(time.Until(due))
				id := int(mix(uint64(i+1)) % uint64(len(d.tags)))
				begin := time.Now()
				var took time.Duration
				if kind == 0 {
					took = window(db, d, id, i%28, 4)
				} else {
					took = latest(db, d, id, true)
				}
				arrival[kind] = append(arrival[kind], begin.Sub(due)+took)
				service[kind] = append(service[kind], took)
			}
		}()
	}
	step := 0
	for i, j := seed, 0; i < len(d.points); j++ {
		due := start.Add(time.Duration(i-seed) * time.Second / target)
		time.Sleep(time.Until(due))
		end := min(len(d.points), i+count(j, r.Batch))
		check(db.WriteBatch(d.points[i:end]))
		i = end
		if (i-seed)*8 >= timed*(step+1) {
			p, s := db.ResearchQueue()
			expected := start.Add(time.Duration(i-seed) * time.Second / target)
			now := time.Now()
			r.Queue = append(r.Queue, queueSample{step + 1, p, s, float64(now.Sub(start)) / 1e6, float64(now.Sub(expected)) / 1e6, db.Stats().Commits})
			mark("liveWindow")
			step++
		}
	}
	wg.Wait()
	r.LiveWindow, r.LiveLatest = dist(arrival[0]), dist(arrival[1])
	r.ServiceWindow, r.ServiceLatest = dist(service[0]), dist(service[1])
}
