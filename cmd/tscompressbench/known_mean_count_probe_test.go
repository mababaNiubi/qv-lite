//go:build qv_tick_grid_probe

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func TestKnownMeanCount(t *testing.T) {
	root := os.Getenv("QV_FIELD_DATA_DIR")
	if root == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the cached household power data")
	}
	raw := readFieldFloatWork(t, filepath.Join(root, "household_power_consumption.txt"), "power", 15360,
		[]fieldWindow{{"first", 300000}, {"repeat", 800000}, {"new", 1200000}}, []string{"Global_active_power"})
	for i, w := range raw {
		mean, counts := powerMeansWithCounts(w)
		mean.name = w.name
		t.Run(mean.name, func(t *testing.T) { measureKnownMean(t, mean, counts) })
		if i != len(raw)-1 {
			continue
		}
		// Controlled outages on a copy: in the later block retain at most
		// seven actual readings per bucket, at their original timestamps.
		mixed := w
		mixed.blocks = slices.Clone(w.blocks)
		later := &mixed.blocks[1]
		later.valid = bytes.Clone(later.valid)
		for i := range later.words {
			if i%15 >= 7 {
				later.valid[i/8] &^= 1 << (i % 8)
			}
		}
		m, counts := powerMeansWithCounts(mixed)
		m.name = "control-15-then-7"
		t.Run(m.name, func(t *testing.T) { measureKnownMean(t, m, counts) })
	}
}

func measureKnownMean(t *testing.T, w workload, counts [16]int) {
	t.Helper()
	t.Cleanup(func() {
		columncodec.SetTickGridMeanCount(0)
		columncodec.SetTickGridReduction(false)
		columncodec.SetTickGridProbe(false)
	})
	stamps, _, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	arms := [...]struct {
		name    string
		enabled bool
		hint    byte
	}{
		{"decimal", false, 0}, {"inferred", true, 0}, {"count15", true, 15}, {"count7", true, 7},
	}
	var original [][]byte
	var sizes [len(arms)]int64
	var accepted [len(arms)]int
	var costs [len(arms)][3][]float64
	// Every arm occupies each timing position once. A fresh file is reopened
	// for each comparison, with the actual timestamps and nulls.
	orders := [...][4]int{{0, 1, 3, 2}, {1, 2, 0, 3}, {2, 3, 1, 0}, {3, 0, 2, 1}}
	for round, order := range orders {
		for _, i := range order {
			arm := arms[i]
			columncodec.SetTickGridProbe(arm.enabled)
			columncodec.SetTickGridReduction(arm.enabled)
			columncodec.SetTickGridMeanCount(arm.hint)
			codec := reviewColumnCodec(arm.name, floatColumn, columncodec.Options{Strategy: columncodec.TickRepairs, Decimal: true, Places: 3, TileRows: 512})
			result := measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, fmt.Sprintf("%d-%s.tsb", round, arm.name)))
			enc, dec := tickGridColumnCosts(t, w, codec)
			for op, v := range [...]float64{enc, result.totalCost, dec} {
				costs[i][op] = append(costs[i][op], v)
			}
			if round != 0 {
				if sizes[i] != result.diskBytes {
					t.Fatal("file size changed between timing rounds")
				}
				continue
			}
			sizes[i] = result.diskBytes
			for j, f := range w.blocks {
				b, err := codec.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 {
					original = append(original, bytes.Clone(b))
					continue
				}
				var usage columncodec.TickGridUsage
				if err := usage.Inspect(b); err != nil {
					t.Fatal(err)
				}
				accepted[i] += usage.Rows
				if (usage.Rows == 0) != bytes.Equal(original[j], b) {
					t.Fatal("fallback payload differs from decimal")
				}
			}
		}
	}
	t.Logf("MEAN_CONTRIBUTORS %s %v", w.name, counts)
	for i, arm := range arms {
		var median [3]float64
		for j, v := range costs[i] {
			slices.Sort(v)
			median[j] = (v[1] + v[2]) / 2
		}
		t.Logf("MEAN_COUNT %s %s %d %d %.2f %.2f %.2f %s", w.name, arm.name, sizes[i], accepted[i], median[0], median[1], median[2], cooperativeTimingUnit)
	}
}
