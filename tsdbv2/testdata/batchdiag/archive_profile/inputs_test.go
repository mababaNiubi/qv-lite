package tsdbv2

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
)

type profileData struct {
	tags   []string
	series [][]Sample
	points []Point
}

func (d *profileData) add(t *testing.T, id int, ts int64, value float64) {
	if id < 0 || id >= len(d.tags) {
		t.Fatal("invalid series", id)
	}
	s := d.series[id]
	if len(s) > 0 && s[len(s)-1].Tms >= ts {
		t.Fatal("unordered profile input")
	}
	d.series[id] = append(s, Sample{Tms: ts, V: value})
	d.points = append(d.points, Point{Tag: d.tags[id], Timestamp: ts, Value: value})
}

func panelData(t *testing.T, name string) *profileData {
	raw, err := os.ReadFile(filepath.Join(os.Getenv("QV_PROFILE_INPUT"), name+".bin"))
	if err != nil {
		t.Fatal(err)
	}
	r := bytes.NewReader(raw)
	var h struct {
		Magic [4]byte
		Tags  uint32
		Rows  uint64
	}
	if err := binary.Read(r, binary.LittleEndian, &h); err != nil || string(h.Magic[:]) != "PAN1" || h.Tags == 0 || uint64(h.Tags) > h.Rows || h.Rows > uint64(r.Len()/20) {
		t.Fatal("invalid panel header", err)
	}
	d := &profileData{tags: make([]string, h.Tags), series: make([][]Sample, h.Tags), points: make([]Point, 0, h.Rows)}
	for i := range d.tags {
		var n uint16
		if err := binary.Read(r, binary.LittleEndian, &n); err != nil || n == 0 || int(n) > r.Len() {
			t.Fatal("invalid tag", err)
		}
		buf := make([]byte, n)
		if _, err := r.Read(buf); err != nil {
			t.Fatal(err)
		}
		d.tags[i] = string(buf)
	}
	if uint64(r.Len()) != 20*h.Rows {
		t.Fatal("invalid row body")
	}
	for body := raw[len(raw)-r.Len():]; len(body) > 0; body = body[20:] {
		ts := int64(binary.LittleEndian.Uint64(body))
		id := int(binary.LittleEndian.Uint32(body[8:]))
		d.add(t, id, ts, math.Float64frombits(binary.LittleEndian.Uint64(body[12:])))
	}
	return d
}

func shortSeriesData(t *testing.T, dropout bool) *profileData {
	const tags, rounds = 8192, 16
	d := &profileData{tags: make([]string, tags), series: make([][]Sample, tags), points: make([]Point, 0, tags*rounds)}
	for i := range tags {
		d.tags[i] = fmt.Sprintf("s/%05d", i)
	}
	for k := range rounds {
		for id := range tags {
			if dropout && id%4 != 0 && k == (id/4)%rounds {
				continue
			}
			d.add(t, id, 1704067200000000000+int64(k)*1000000, float64((k/3+id*19)%9761-4000)/100)
		}
	}
	return d
}
