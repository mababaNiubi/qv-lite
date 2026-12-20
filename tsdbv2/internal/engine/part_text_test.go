package engine

import (
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func TestTextArchiveFrameBoundsAndMerge(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "data"), 0755); err != nil {
		t.Fatal(err)
	}
	s, err := openPartStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	s.kind, s.noCompress = columncodec.String, true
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
	w := s.newWriter(0, nil)
	randBytes := rand.New(rand.NewSource(35))
	var want []payloadSample
	for i := range 34 {
		size := MaxTextBytes
		if i%2 == 0 {
			size = 17
		}
		b := make([]byte, size)
		for j := range b {
			b[j] = byte(32 + randBytes.Intn(95))
		}
		want = append(want, payloadSample{Tms: int64(i), V: string(b)})
		if err := w.addPayload(7, []int64{int64(i)}, []string{string(b)}); err != nil {
			t.Fatal(err)
		}
	}
	a := seal(w)
	w = s.newWriter(0, nil)
	if err := w.addPayload(7, []int64{1}, []string{""}); err != nil {
		t.Fatal(err)
	}
	b := seal(w)
	// Both inputs are short. The final variable run is still buffered when
	// the merge cursor reaches EOF.
	tiny := s.newWriter(0, nil)
	if err := tiny.addPayload(7, []int64{2}, []string{"x"}); err != nil {
		t.Fatal(err)
	}
	short, _, err := (&Table{parts: s}).mergeParts(0, []*part{b, seal(tiny)}, 0)
	if err != nil || short == nil || short.rows != 2 {
		t.Fatalf("lost short text merge: %v", err)
	}
	w = s.newWriter(0, nil)
	w.merged = true
	if err := mergeRows(w, []*part{a, b}, 0); err != nil {
		t.Fatal(err)
	}
	p := seal(w)
	p, err = s.open(partRef{ID: p.id, Partition: p.pid})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.foff) < 2 {
		t.Fatalf("maximum-sized text was not split across frames")
	}
	buf := new(readBuf)
	for i := range p.foff {
		raw, err := p.frame(i, buf)
		if err != nil || len(raw) > qvp.FrameLimit {
			t.Fatalf("frame %d raw bytes %d, error %v", i, len(raw), err)
		}
	}
	want[1].V = ""
	got, err := p.readText(7, 0, 40, nil, buf)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("merged text range: %d rows, err %v", len(got), err)
	}
	last, ok, err := p.latestText(7, 0, buf)
	if err != nil || !ok || last != want[len(want)-1] {
		t.Fatalf("last text time %d, length %d, err %v", last.Tms, len(last.V), err)
	}
	if _, err := p.readWords(7, 0, 40, nil, buf); err == nil {
		t.Fatal("text opened as words")
	}
	bad := s.newWriter(0, nil)
	defer bad.abort()
	if err := bad.addPayload(1, []int64{0}, []string{strings.Repeat("a", MaxTextBytes+1)}); err == nil {
		t.Fatal("oversized text accepted")
	}
}
