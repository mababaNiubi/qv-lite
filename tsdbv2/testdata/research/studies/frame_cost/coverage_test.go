package tsdbv2

import (
	"math/rand/v2"
	"os"
	"sort"
	"testing"
	"time"
)

type windowCoverage struct {
	DecodedRows, Runs, Returned, ContributingRuns int
	DisjointRows, DisjointRuns                    int
}

// Inspect the exact timestamp span of each target run chosen by the stock
// group directory. Compare every count with the separately captured API trace.
func TestFieldWindowCoverage(t *testing.T) {
	root := os.Getenv("QV_COST_DB")
	if root == "" {
		t.Skip("frame_cost/run_probe.py")
	}
	db, err := Open(root, Options{PartitionInterval: 31 * 24 * time.Hour, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	d := panelData(t, os.Getenv("QV_CLOCK_INPUT"))
	s := db.acquire()
	defer db.release(s)
	indices := make(map[*part]map[groupRef]int)
	for _, p := range s.parts {
		indices[p] = make(map[groupRef]int, p.dir.n)
		for i := range p.dir.n {
			indices[p][p.dir.group(i)] = i
		}
	}
	rng := rand.New(rand.NewPCG(62873, 30431))
	var eligible []int
	for _, id := range rng.Perm(len(d.tags)) {
		if len(d.series[id]) >= 4 {
			eligible = append(eligible, id)
		}
	}
	out := make([]windowCoverage, 256)
	for i := range out {
		id := eligible[rng.IntN(len(eligible))]
		h := d.series[id]
		lo := rng.IntN(len(h) - 3)
		start, end := h[lo].Tms, h[lo+3].Tms
		sid := db.cat.resolve(d.tags[id]).id
		c := &out[i]
		for _, p := range s.parts {
			if p.minTs > end || p.maxTs < start {
				continue
			}
			reader := newPartReader(p, new(readBuf))
			for _, g := range p.hits(sid, start, end, nil) {
				err := reader.visitGroup(g, true, sid, func(_ uint32, ts []int64, val []float64) {
					c.Runs++
					c.DecodedRows += len(ts)
					if ts[len(ts)-1] < start || ts[0] > end {
						j := indices[p][g]
						if p.dir.sidLo[j] == p.dir.sidHi[j] {
							t.Fatal("disjoint target in single-series group")
						}
						c.DisjointRows += len(ts)
						c.DisjointRuns++
						return
					}
					previous := c.Returned
					for k := sort.Search(len(ts), func(k int) bool { return ts[k] >= start }); k < len(ts) && ts[k] <= end; k++ {
						if c.Returned >= 4 {
							t.Fatal("too many points")
						}
						checkProfileRow(t, Sample{Tms: ts[k], V: val[k]}, h[lo+c.Returned])
						c.Returned++
					}
					if c.Returned > previous {
						c.ContributingRuns++
					}
				})
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		if c.Returned != 4 {
			t.Fatal("window", i, c)
		}
	}
	saveProbe(t, os.Getenv("QV_COST_RESULT"), out)
}
