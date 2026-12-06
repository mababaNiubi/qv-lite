package main

import (
	"fmt"
	"math"
	"os"
	"time"
)

type workload struct {
	field                        *fieldSeries
	exact                        bool
	name                         string
	tags                         []string
	epochs, seedEpochs, pps, qps int
	step                         int64
}

const epoch0 = int64(1704067200) * int64(time.Second)

func dataset(name string) workload {
	var n int
	w := workload{name: name, step: int64(time.Second), exact: os.Getenv("QV_BENCH_EXACT") == "1"}
	switch name {
	case "steady", "cluster", "late":
		n, w.epochs, w.seedEpochs, w.pps, w.qps = 1000, 512, 32, 450000, 480
	case "dup":
		n, w.epochs, w.seedEpochs, w.pps, w.qps = 1000, 480, 32, 450000, 480
	case "cardinality":
		n, w.epochs, w.seedEpochs, w.pps, w.qps = 100000, 16, 4, 1000000, 800
	case "dense", "noise", "wave", "ieee":
		n, w.epochs, w.seedEpochs, w.pps, w.qps = 1, 1048576, 4096, 450000, 480
		w.step = int64(time.Millisecond)
	case "wind":
		field, err := readWind(os.Getenv("QV_WIND_CSV"))
		check(err)
		w.field = field
		n, w.epochs = 1, len(field.times)
	case "field":
		field, err := readField(os.Getenv("QV_FIELD_CSV"), os.Getenv("QV_FIELD_COLUMN"))
		check(err)
		w.field = field
		n, w.epochs = 1, len(field.times)
	case "smoke":
		n, w.epochs, w.seedEpochs, w.pps, w.qps = 40, 64, 8, 140000, 240
	default:
		panic("unknown dataset")
	}
	w.tags = make([]string, n)
	for i := range w.tags {
		w.tags[i] = fmt.Sprintf("plant/sensor/%06d", i)
	}
	if name == "wind" {
		w.tags[0] = "NOAA/41001/wind_spd"
	} else if name == "field" {
		w.tags[0] = os.Getenv("QV_FIELD_COLUMN")
	}
	return w
}

func mix(v uint64) uint64 {
	v += 0x9e3779b97f4a7c15
	v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9
	v = (v ^ (v >> 27)) * 0x94d049bb133111eb
	return v ^ (v >> 31)
}
func (w workload) value(id, k int) float64 {
	if w.field != nil {
		if w.exact {
			return w.field.values[k]
		}
		return math.Round(w.field.values[k]*10) / 10
	}
	if w.name == "wave" {
		return 20 + 7*math.Sin(float64(k)/47)
	}
	if w.name == "ieee" {
		return math.Float64frombits(mix(uint64(k)))
	}
	if w.name == "dense" {
		return float64(12300+k) / 100
	}
	if w.name == "noise" {
		return float64(mix(uint64(k))%60000) / 100
	}
	return float64(int(mix(uint64(id))%10000)+(k+id%7)/(3+id%8)) / 100
}
func (w workload) ts(k int) int64 {
	if w.field != nil {
		return w.field.times[k]
	}
	return epoch0 + int64(k)*w.step
}
func (w workload) validate(v float64, id, k int) error {
	want := w.value(id, k)
	if w.exact {
		if math.Float64bits(v) != math.Float64bits(want) {
			return fmt.Errorf("tag %d epoch %d stored bits %016x want %016x", id, k, math.Float64bits(v), math.Float64bits(want))
		}
		return nil
	}
	if math.IsNaN(v) || math.Abs(v-want) > 1e-8 {
		return fmt.Errorf("tag %d epoch %d stored %.16g want %.16g", id, k, v, want)
	}
	return nil
}

func (w workload) inputs() int {
	if w.name == "dup" {
		return len(w.tags) * 512
	}
	return len(w.tags) * w.epochs
}
