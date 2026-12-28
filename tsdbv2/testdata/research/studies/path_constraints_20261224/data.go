//go:build ignore

package main

import (
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
)

func synthetic() {
	for j, name := range []string{"random_bits", "uniform_ticks", "constant", "drift_reset", "level_jump", "rounded_step", "multiscale", "prec_switch", "sparse", "ulp_noise", "negative_wide", "nonfinite", "jitter_step", "random_walk"} {
		rng := rand.New(rand.NewSource(8421 + int64(j)))
		x := make([]uint64, 65537)
		v := 0.0
		for i := range x {
			switch j {
			case 0:
				x[i] = rng.Uint64()
				continue
			case 1:
				v = float64(rng.Intn(10000000)-5000000) / 10000
			case 2:
				v = 11.25
			case 3:
				v = float64(i%1987) * 0.001
			case 4:
				v = float64((i/317)%3)*2000 + rng.NormFloat64()
			case 5:
				v = math.Round(float64(rng.Intn(101)-50)*3141.59265) / 10000
			case 6:
				v = math.Ldexp(rng.Float64(), rng.Intn(500)-250)
			case 7:
				v = float64(rng.Intn(451)) / 100
				if i%173 < 87 {
					v = float64(float32(v))
				}
			case 8:
				v = 0
				if i%137 == 2 {
					v = rng.Float64()
				}
			case 9:
				x[i] = math.Float64bits(30) + uint64(rng.Intn(8))
				continue
			case 10:
				v = float64(float32(-float64(rng.Intn(512)) / 100))
			case 11:
				x[i] = []uint64{0, 1 << 63, 0x7ff800000000abcd, 0xfff0000000000000, 1}[i%5]
				continue
			case 12:
				v = float64(rng.Intn(150)*853+rng.Intn(5)-2) / 10000
			case 13:
				v = math.Round((v+rng.NormFloat64())*1e4) / 1e4
			}
			x[i] = math.Float64bits(v)
		}
		measure(name, j, x, "control")
	}
}
func extra(path, name string) {
	data, e := os.ReadFile(path)
	must(e == nil && string(data[:4]) == "PAN1")
	le := binary.LittleEndian
	lines := make([][]uint64, le.Uint32(data[4:]))
	p := 16
	for range lines {
		p += 2 + int(le.Uint16(data[p:]))
	}
	for ; p < len(data); p += 20 {
		i := le.Uint32(data[p+8:])
		lines[i] = append(lines[i], le.Uint64(data[p+12:]))
	}
	for id, x := range lines {
		measure(name, id, x, "external")
	}
}
func panels() {
	train := os.Args[2] == "train"
	names := []string{"field", "bdg"}
	if !train {
		names = append(names, "building-all", "buoy", "hourly-mixed", "hourly-strict", "daily-gaps", "all-five", "room-jitter", "parking", "ghcn-2024-01")
	}
	for _, name := range names {
		var meta input
		data, e := os.ReadFile(os.Args[1] + "/" + name + ".json")
		must(e == nil && json.Unmarshal(data, &meta) == nil)
		used := map[int]bool{}
		for _, g := range meta.Groups {
			for _, id := range g.IDs {
				used[id] = true
			}
		}
		for id, x := range read(os.Args[1], name, !train) {
			part := "panel"
			if name == "field" || name == "bdg" {
				part = "holdout"
				if used[id] {
					part = "train"
				}
			}
			measure(name, id, x, part)
		}
	}
	if !train {
		extra("bin/audit/v2spike/clock-steps-v5/sustained/panels/bdg-2016-q1.bin", "bdg2016q1")
		synthetic()
	}
}
func external() {
	files, err := filepath.Glob("bin/audit/v2spike/codec-layout-v5/_build/fields/*.csv")
	must(err == nil && len(files) == 7)
	for j, p := range files {
		f, e := os.Open(p)
		must(e == nil)
		lines, e := csv.NewReader(f).ReadAll()
		must(e == nil)
		f.Close()
		x := make([]uint64, 0, len(lines)-1)
		for _, r := range lines[1:] {
			v, e := strconv.ParseFloat(r[1], 64)
			must(e == nil)
			x = append(x, math.Float64bits(v))
		}
		measure(filepath.Base(p), j, x, "extra")
	}
}
