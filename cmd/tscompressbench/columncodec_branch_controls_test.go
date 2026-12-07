package main

import (
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

type columnBranchControl struct {
	name string
	opts columncodec.Options
}

// Isolate properties that change the choice while keeping the relevant
// histogram, exception count, or value range fixed. These are mechanism
// controls. Public holdouts use the separate field policy probe.
func TestColumnCodecBranchControls(t *testing.T) {
	if os.Getenv("QV_COLUMN_BRANCH_CONTROLS") != "1" {
		t.Skip("set QV_COLUMN_BRANCH_CONTROLS=1 for paired BlockFile comparisons")
	}
	const rows = 4096
	raw := columnBranchControl{"raw", columncodec.Options{Strategy: columncodec.Raw}}
	auto := columnBranchControl{"auto", columncodec.Options{}}
	decimal := columnBranchControl{"auto", columncodec.Options{Decimal: true, Places: 3}}

	// Same two states and counts. Only the order changes.
	for _, test := range []struct {
		name string
		kind columnType
	}{{"text", stringColumn}, {"bool", boolColumn}, {"integer", integerColumn}} {
		for _, order := range []string{"runs", "alternating", "shuffled"} {
			states := make([]int, rows)
			for i := range states {
				if order == "alternating" {
					states[i] = i % 2
				} else {
					states[i] = i / (rows / 2)
				}
			}
			if order == "shuffled" {
				rng := rand.New(rand.NewPCG(809, 41))
				rng.Shuffle(rows, func(i, j int) { states[i], states[j] = states[j], states[i] })
			}
			c := (column{kind: test.kind}).resize(rows)
			for i, id := range states {
				switch test.kind {
				case stringColumn:
					c.text[i] = [...]string{"state: cooling", "state: fan only"}[id]
				case boolColumn:
					c.words[i] = uint64(id)
				case integerColumn:
					c.words[i] = [...]uint64{70019, 901377}[id]
				}
			}
			measureColumnBranchControl(t, test.name+"-"+order, c, raw, auto)
		}
	}

	// Each cycle contains the identical collection of values. Rotating
	// each cycle moves the phase of a row-lag predictor's reference.
	const period = 64
	for _, name := range []string{"stable-phase", "drifting-phase", "scrambled-phase"} {
		offsets := make([]int, rows/period)
		rng := rand.New(rand.NewPCG(809, 53))
		for cycle := range offsets {
			switch name {
			case "drifting-phase":
				offsets[cycle] = cycle
			case "scrambled-phase":
				offsets[cycle] = rng.IntN(period)
			}
		}
		c := (column{kind: floatColumn}).resize(rows)
		for i := range c.words {
			phase := float64((i+offsets[i/period])%period) * (2 * math.Pi / period)
			q := math.Round(1000 * (4*math.Sin(phase) + 0.3*math.Sin(3*phase)))
			c.words[i] = math.Float64bits(q / 1000)
		}
		measureColumnBranchControl(t, name, c, decimal,
			columnBranchControl{"periodic-ticks", columncodec.Options{Strategy: columncodec.Periodic, Period: period, Decimal: true, Places: 3}},
			columnBranchControl{"periodic-xor", columncodec.Options{Strategy: columncodec.Periodic, Period: period}})
	}

	// The integer grid and the exact set of correction sizes stay fixed.
	// Change only their positions, or hold the positions fixed and widen
	// and diversify the corrections.
	for _, name := range []string{"repairs-scattered", "repairs-clustered", "repairs-wide-repeated", "repairs-wide-distinct"} {
		c := (column{kind: floatColumn}).resize(rows)
		for i := range c.words {
			q := 49120 + (i*29+i/7)%341
			c.words[i] = math.Float64bits(float64(q) / 1000)
		}
		for i := range 96 {
			row := 29 + 39*i
			change := uint64(1)
			if name == "repairs-clustered" {
				row = rows/2 + i
			}
			if name == "repairs-wide-repeated" {
				change = 1 << 30
			} else if name == "repairs-wide-distinct" {
				change = (1 << 30) + uint64(i)*7919
			}
			c.words[row] += change
		}
		measureColumnBranchControl(t, name, c, decimal,
			columnBranchControl{"integer-ticks", columncodec.Options{Strategy: columncodec.IntegerTicks, Decimal: true, Places: 3}},
			columnBranchControl{"split-tail", columncodec.Options{Strategy: columncodec.SplitTail, Decimal: true, Places: 3}},
			columnBranchControl{"tick-repairs", columncodec.Options{Strategy: columncodec.TickRepairs, Decimal: true, Places: 3}})
	}

	// Preserve the exact normal and exceptional value multisets across the
	// two sequences. Relocate the same outliers beside each other.
	for _, name := range []string{"spikes-absent", "spikes-isolated", "spikes-clustered"} {
		c := (column{kind: floatColumn}).resize(rows)
		for i := range c.words {
			c.words[i] = math.Float64bits(11) + uint64(i*11+i%19)
		}
		if name != "spikes-absent" {
			for i := range 64 {
				c.words[37+57*i] = math.Float64bits(21 + float64(i)/64)
			}
			if name == "spikes-clustered" {
				for i := range 64 {
					source, target := 37+57*i, rows-64+i
					c.words[source], c.words[target] = c.words[target], c.words[source]
				}
			}
		}
		measureColumnBranchControl(t, name, c, auto,
			columnBranchControl{"sparse-spikes", columncodec.Options{Strategy: columncodec.SparseSpikes}})
	}
}

func measureColumnBranchControl(t *testing.T, name string, c column, routes ...columnBranchControl) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		w := workload{name: name, blocks: []fixture{prepare(c)}}
		stamps, _, err := floatProbeTimes(w)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		for _, route := range routes {
			route.opts.TileRows = c.rows()
			codec := reviewColumnCodec(route.name, c.kind, route.opts)
			payload, err := codec.encode(w.blocks[0])
			if err != nil || len(payload) < 6 || string(payload[:4]) != "QVC\x01" || payload[5] != 0 {
				t.Fatalf("expected a QVC block without a validity bitmap: %v", err)
			}
			r := byteReader{b: payload[6:]}
			rows, tileRows := r.uvarint(), r.uvarint()
			mode := r.take(1)
			if r.err != nil || rows != uint64(c.rows()) || tileRows != rows {
				t.Fatal("expected exactly one value tile")
			}
			t.Logf("QVC_MODE %s %s %d", name, route.name, mode[0])
			measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
			logFieldDecodeCost(t, w, codec)
		}
	})
}
