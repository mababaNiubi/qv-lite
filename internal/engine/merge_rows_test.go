package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/qvp"
)

func TestMergeNumericRunsAndDamagedFrame(t *testing.T) {
	for _, fixture := range []struct {
		name string
		kind columncodec.Kind
		runs [][]uint64
	}{
		{"float", columncodec.Float64, [][]uint64{{0x3ff0000000000000, 1 << 63, 0x7ff8000000000001}, {0}, {2, 1}}},
		{"integer", columncodec.Int64, [][]uint64{{^uint64(0), 1 << 63, 9}, {0}, {2, 1}}},
		{"boolean", columncodec.Bool, [][]uint64{{1, 0, 1}, {0}, {0, 1}}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "data"), 0755); err != nil {
				t.Fatal(err)
			}
			store, err := openPartStore(dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			store.kind = fixture.kind
			store.valueOptions.Strategy = columncodec.BytePlanes
			w := store.newWriter(0, nil)
			defer w.abort()
			for i, words := range fixture.runs {
				// The first two runs share a group. The third loads another
				// frame through the same cursor after the shorter run.
				if i == 2 {
					w.closeGroup()
					w.emitFrame()
				}
				if err := w.g.AddWords(uint32(i+1), []int64{10, 20, 30}[:len(words)], words); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.finish(); err != nil {
				t.Fatal(err)
			}
			p, err := w.seal()
			if err != nil {
				t.Fatal(err)
			}
			db := &Table{parts: store}
			merged, _, err := db.mergeParts(0, []*part{p}, 0)
			if err != nil || merged == nil {
				t.Fatalf("merge: %v", err)
			}
			for i, words := range fixture.runs {
				want := make([]wordSample, len(words))
				for j, word := range words {
					want[j] = wordSample{Tms: int64(10 * (j + 1)), V: word}
				}
				got, err := merged.readWords(uint32(i+1), 0, 30, nil, new(readBuf))
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("run %d: got %+v, want %+v, err %v", i, got, want, err)
				}
			}

			original := make([]byte, p.dirOff)
			if _, err := p.f.ReadAt(original, 0); err != nil {
				t.Fatal(err)
			}
			// Rebuild the final frame as plain bytes so corruption reaches the
			// intended validation layer regardless of the writer's compression choice.
			decoded, err := p.frame(1, new(readBuf))
			if err != nil {
				t.Fatal(err)
			}
			header := qvp.FrameHeader(decoded, decoded, qvp.PlainFrame)
			original = append(original[:p.foff[1]], header[:]...)
			original = append(original, decoded...)
			for _, damage := range []string{"checksum", "value column"} {
				t.Run(damage, func(t *testing.T) {
					body := bytes.Clone(original)
					frame := body[p.foff[1]:]
					raw := frame[qvp.FrameHeaderSize:]
					group, err := qvp.OpenGroup(raw)
					if err != nil {
						t.Fatal(err)
					}
					run, err := group.Next()
					if err != nil {
						t.Fatal(err)
					}
					run.Values[0] ^= 1
					if damage == "value column" {
						// Pass the outer checksum so the reused numeric decoder
						// must reject the malformed value column itself.
						header := qvp.FrameHeader(raw, raw, qvp.PlainFrame)
						copy(frame, header[:])
					}
					old, end := p.f, p.dirOff
					p.f, p.dirOff = bytes.NewReader(body), int64(len(body))
					defer func() { p.f, p.dirOff = old, end }()
					if output, _, err := db.mergeParts(0, []*part{p}, 0); output != nil || !errors.Is(err, errCorrupt) {
						t.Fatalf("merge returned output %v, err %v", output != nil, err)
					}
				})
			}
		})
	}
}

// Interleaved timestamps and overwrites cross input frames and merged
// group boundaries. The winner on ties must be independent of heap shape.
func TestMergeInterleavedSeriesAcrossGroups(t *testing.T) {
	dir := t.TempDir()
	o := Options{maxParts: 4, FlushInterval: -1}
	db, err := openTestTable(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const rows = 13003
	var model [rows]float64
	var exists [rows]bool
	for pass := range 5 {
		var batch []Point
		for ts := pass % 3; ts < rows; ts += 3 {
			v := float64(pass*rows + ts)
			batch = append(batch, Point{"dense", int64(ts), v}, Point{"mirror", int64(ts), -v})
			model[ts], exists[ts] = v, true
		}
		if err := db.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if db.Stats().Merges != 1 || db.PartCount() != 1 {
		t.Fatal("expected one merged extent")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openTestTable(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"dense", "mirror"} {
		got, err := db.Query(tag, 0, rows-1)
		if err != nil || len(got) != rows {
			t.Fatalf("%s: got %d rows, %v", tag, len(got), err)
		}
		for ts, r := range got {
			v := model[ts]
			if tag == "mirror" {
				v = -v
			}
			if !exists[ts] || r != (Sample{int64(ts), v}) {
				t.Fatalf("%s[%d]=%v, want %v", tag, ts, r, v)
			}
		}
	}
}
