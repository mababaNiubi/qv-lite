package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	v2 "github.com/mababaNiubi/qv-lite/tsdbv2"
)

type dataset struct {
	name    string
	tags    []string
	points  []v2.Point
	history [][]v2.Sample
}

func newData(name string, tags, n int) *dataset {
	d := &dataset{name: name, tags: make([]string, tags), points: make([]v2.Point, 0, n), history: make([][]v2.Sample, tags)}
	for i := range tags {
		d.tags[i] = fmt.Sprintf("s/%05d", i)
		d.history[i] = make([]v2.Sample, 0, n/tags)
	}
	return d
}
func (d *dataset) add(id int, ts int64, v float64) {
	h := d.history[id]
	if len(h) > 0 && ts <= h[len(h)-1].Tms {
		panic("unordered input")
	}
	d.points = append(d.points, v2.Point{Tag: d.tags[id], Timestamp: ts, Value: v})
	d.history[id] = append(h, v2.Sample{Tms: ts, V: v})
}
func mix(v uint64) uint64 {
	v += 0x9e3779b97f4a7c15
	v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9
	v = (v ^ (v >> 27)) * 0x94d049bb133111eb
	return v ^ (v >> 31)
}
func loadData(name string) *dataset {
	const base = int64(1704067200) * int64(time.Second)
	tags, epochs := 1, 131072
	switch name {
	case "sparse", "two-rate", "regime", "ulp-ramp", "wide":
	case "aligned", "independent":
		tags, epochs = 8192, 16
	case "steady":
		tags, epochs = 1000, 2048
	case "spill":
		epochs = 1572864
	default:
		src, err := os.ReadFile(filepath.Join(os.Getenv("QV_SPLIT_FIELDS"), name+".bin"))
		check(err)
		if len(src)%16 != 0 || len(src) < 64 {
			panic("bad field")
		}
		d := newData(name, 1, len(src)/16)
		for len(src) > 0 {
			d.add(0, int64(binary.LittleEndian.Uint64(src)), math.Float64frombits(binary.LittleEndian.Uint64(src[8:])))
			src = src[16:]
		}
		return d
	}
	d := newData(name, tags, tags*epochs)
	a, b := int64(0), int64(1)
	ref := math.Float64bits(float64(float32(23.456789)))
	for k := range epochs {
		for id := range tags {
			ts := base + int64(k)*int64(time.Millisecond)
			v := float64((k/3+id*19)%9761-4000) / 100
			exception := false
			switch name {
			case "sparse":
				exception = k%509 == 127
			case "two-rate":
				if a < b {
					ts = base + a*1e6
					a += 10
				} else {
					ts = base + b*1e6
					b += 14
					exception = true
				}
			case "regime":
				switch (k / 256) % 4 {
				case 0:
					exception = k%251 == 5
				case 1:
					exception = k%3 == 1
				case 2:
					exception = true
				}
			case "ulp-ramp":
				v = math.Float64frombits(ref + uint64(k%192) - 96)
			case "wide":
				v = math.Float64frombits(mix(uint64(k)))
			case "aligned":
				exception = k == 5 || k == 12
			case "independent":
				exception = (k+id)%13 == 3
			case "steady":
				exception = (k+id)%41 == 0 || ((k/192+id/101)%7 == 5 && k%3 == 0)
			case "spill":
				u := mix(uint64(k))
				v = float64(int64(u%100000000000)-50000000000) / 1000
				if k%2 == 1 {
					v = math.Float64frombits((u & 0x000fffffffffffff) | 0x4030000000000000)
				}
			}
			if exception {
				v = math.Nextafter(v, math.Inf(1))
			}
			d.add(id, ts, v)
		}
	}
	return d
}
