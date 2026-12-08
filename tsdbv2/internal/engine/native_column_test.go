package engine

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func TestDenseNativeValueColumn(t *testing.T) {
	for kind, values := range map[columncodec.Kind][]uint64{
		columncodec.Int64: {1 << 63, 1<<63 - 1, 1<<53 + 1, ^uint64(0), 0},
		columncodec.Bool:  {0, 1, 1, 0},
	} {
		e := valueColumnEncoder{kind: kind}
		b, err := e.appendWords(nil, values)
		if err != nil {
			t.Fatal(err)
		}
		out, err := decodeValueWords(b, len(values), kind)
		if err != nil || !slices.Equal(out, values) {
			t.Fatalf("kind %d: %v %x", kind, err, out)
		}
		if _, err := decodeValueColumn(b, len(values), nil); !errors.Is(err, errCorrupt) {
			t.Fatalf("kind %d accepted by float reader: %v", kind, err)
		}
	}
	e := valueColumnEncoder{kind: columncodec.Bool}
	if _, err := e.appendWords(nil, []uint64{2}); err == nil {
		t.Fatal("accepted noncanonical boolean")
	}
}

func TestNativeArchiveMergeAndTypeIdentity(t *testing.T) {
	for _, tc := range []struct {
		kind                       columncodec.Kind
		initial, replacement, last uint64
	}{
		{columncodec.Int64, 1 << 63, ^uint64(0), 1<<53 + 1},
		{columncodec.Bool, 1, 0, 1},
	} {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "data"), 0755); err != nil {
			t.Fatal(err)
		}
		s, err := openPartStore(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.close() })
		s.kind = tc.kind
		seal := func(w *partWriter) *part {
			t.Helper()
			if err := w.finish(); err != nil {
				t.Fatal(err)
			}
			p, err := w.seal()
			if err != nil {
				t.Fatal(err)
			}
			return p
		}
		older := s.newWriter(0, nil)
		if err := older.g.addWords(1, []int64{1, 3}, []uint64{tc.initial, tc.last}); err != nil {
			t.Fatal(err)
		}
		a := seal(older)
		newer := s.newWriter(0, nil)
		if err := newer.g.addWords(1, []int64{1}, []uint64{tc.replacement}); err != nil {
			t.Fatal(err)
		}
		b := seal(newer)
		out := s.newWriter(0, nil)
		if err := mergeRows(out, []*part{a, b}, 0); err != nil {
			t.Fatal(err)
		}
		p := seal(out)
		ref := partRef{Partition: p.pid, ID: p.id}
		p, err = s.open(ref)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := p.readWords(1, 0, 3, nil, new(readBuf))
		want := []wordSample{{1, tc.replacement}, {3, tc.last}}
		if err != nil || !slices.Equal(rows, want) {
			t.Fatalf("kind %d rows %+v err %v", tc.kind, rows, err)
		}
		v, ok, err := p.latestWord(1, 0, new(readBuf))
		if err != nil || !ok || v != want[1] {
			t.Fatalf("kind %d latest %+v err %v", tc.kind, v, err)
		}
		s.kind = columncodec.Float64
		if _, err := s.open(ref); err == nil || errors.Is(err, errCorrupt) {
			t.Fatalf("opening native extent as float: %v", err)
		}
	}
}
