package engine

import (
	"bytes"
	"errors"
	"testing"
)

func TestRowGroupValueOffsets(t *testing.T) {
	// The two runs share one time vector. Their QVC payloads start at 0 and 1.
	values := []byte{5, 9, 8, 7}
	legacy := []byte{0, 3, 2, 12, 1, 4, 2, 1, 0, 1, 0, 1, 2, 2, 0, 1, 1, 3, 13}
	packed := []byte{0, 0, 3, 2, 10, 1, 4, 2, 1, 0, 1, 1, 2, 2, 0, 1, 3, 13}
	for _, header := range [][]byte{legacy, packed} {
		g, err := openRowGroup(append(bytes.Clone(header), values...))
		if err != nil {
			t.Fatal(err)
		}
		for i, want := range [][]byte{values[:1], values[1:]} {
			run, err := g.next()
			if err != nil || run.sid != uint32(i+1) || !bytes.Equal(run.times, []byte{13}) || !bytes.Equal(run.values, want) {
				t.Fatalf("run %d: %+v, %v", i, run, err)
			}
		}
	}
	for _, badLength := range []byte{2, 4} {
		raw := append(bytes.Clone(packed), values...)
		raw[len(packed)-2] = badLength // last run ends before or after the value area
		g, err := openRowGroup(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := g.next(); err != nil {
			t.Fatal(err)
		}
		if _, err := g.next(); !errors.Is(err, errCorrupt) {
			t.Fatalf("accepted final value length %d: %v", badLength, err)
		}
	}
}
