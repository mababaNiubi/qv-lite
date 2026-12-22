package tsdbv2

import (
	"encoding/binary"
	"io"
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

type profileReads struct {
	Requests, Frames, FileBytes, Expanded int
	ElapsedUS                             int64
}
type profileReader struct {
	io.ReaderAt
	totals *profileReads
}

func (r profileReader) ReadAt(b []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(b, off)
	if err == nil {
		r.totals.Frames++
		r.totals.FileBytes += n
		r.totals.Expanded += int(binary.LittleEndian.Uint32(b))
	}
	return n, err
}

func checkProfileRow(t *testing.T, got, want Sample) {
	if got.Tms != want.Tms || math.Float64bits(got.V) != math.Float64bits(want.V) {
		t.Fatal("read-back mismatch", got, want)
	}
}

// A fresh DB per query family gives both a cold start. Counting is below
// the DB frame cache, above the OS cache; header bytes are included.
func profileQueries(t *testing.T, root string, opts Options, d *profileData, latest bool) profileReads {
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	var m profileReads
	s := db.acquire()
	for _, p := range s.parts {
		p.f = profileReader{p.f, &m}
	}
	db.release(s)
	rng := rand.New(rand.NewPCG(31991, 482))
	start := time.Now()
	if latest {
		ids := rng.Perm(len(d.tags))
		for _, id := range ids[:min(1000, len(ids))] {
			got, ok, err := db.QueryLatest(d.tags[id])
			if err != nil || !ok {
				t.Fatal("latest", err)
			}
			h := d.series[id]
			checkProfileRow(t, got, h[len(h)-1])
			m.Requests++
		}
	} else {
		for range 256 {
			id := rng.IntN(len(d.tags))
			h := d.series[id]
			i := rng.IntN(len(h) - 3)
			got, err := db.Query(d.tags[id], h[i].Tms, h[i+3].Tms)
			if err != nil || len(got) != 4 {
				t.Fatal("four points", err)
			}
			for j := range got {
				checkProfileRow(t, got[j], h[i+j])
			}
			m.Requests++
		}
	}
	m.ElapsedUS = time.Since(start).Microseconds()
	return m
}

func verifyProfile(t *testing.T, db *DB, d *profileData) int {
	n := 0
	for id, h := range d.series {
		got, err := db.Query(d.tags[id], math.MinInt64, math.MaxInt64)
		if err != nil || len(got) != len(h) {
			t.Fatal("full series", d.tags[id], len(got), len(h), err)
		}
		for i := range h {
			checkProfileRow(t, got[i], h[i])
		}
		n += len(got)
	}
	return n
}
