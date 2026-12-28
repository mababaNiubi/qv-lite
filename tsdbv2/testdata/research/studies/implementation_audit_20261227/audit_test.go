// Run only as a go test -overlay on tsdbv2/internal/engine.
// These are contract probes. A failed assertion identifies an unsatisfied property.
package engine

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

func auditOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestAuditWALWorkspace(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared_%t", prepared), func(t *testing.T) {
			const budget = 64 << 10
			dir := t.TempDir()
			opts := Options{WriteBufferBytes: budget, FlushInterval: -1}
			db, err := openTestTable(dir, opts)
			auditOK(t, err)
			defer db.abandon()
			tag := strings.Repeat("a", 96<<10)
			if prepared {
				tags := make([]string, 8192)
				for i := range tags {
					tags[i] = fmt.Sprintf("s%07d", i)
				}
				_, err := db.PrepareTags(tags)
				auditOK(t, err)
				tag = tags[len(tags)-1]
			}
			db.ingest.mu.Lock()
			db.ingest.timing = true
			db.ingest.mu.Unlock()
			auditOK(t, db.Write(tag, 1, 1))
			auditOK(t, db.Sync())
			db.ingest.mu.Lock()
			written, n := db.ingest.writeBytes, db.ingest.writeN
			db.ingest.mu.Unlock()
			stats := db.WriteBufferStats()
			t.Logf("records=%d payloadBytes=%d budget=%+v", n, written, stats)
			if n != 1 {
				t.Fatal("expected single WAL block")
			}
			db.abandon()
			next, err := openTestTable(dir, opts)
			auditOK(t, err)
			defer func() { auditOK(t, next.Close()) }()
			got, err := next.Query(tag, 1, 1)
			auditOK(t, err)
			if len(got) != 1 || got[0].V != 1 {
				t.Fatal(got)
			}
			t.Logf("replay rows=%d budget=%+v", len(got), next.WriteBufferStats())
			if written > budget {
				t.Errorf("one WAL payload exceeds the whole table budget by %d B", written-budget)
			}
		})
	}
}

type auditManifest struct {
	manifestFile
	failure error
}

func (f auditManifest) Write([]byte) (int, error) { return 0, f.failure }
func TestAuditRejectedCommit(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Sync: Synced, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	auditOK(t, err)
	defer db.abandon()
	denied := errors.New("injected manifest failure")
	db.man.mu.Lock()
	db.man.f = auditManifest{db.man.f, denied}
	db.man.mu.Unlock()
	auditOK(t, db.Write("s", 1, 1))
	err = db.Flush()
	if !errors.Is(err, denied) {
		t.Fatalf("Flush: %v", err)
	}
	stats := db.Stats()
	parts, wm := db.PartCount(), db.man.currentWatermark()
	t.Logf("err=%v commits=%d partsWritten=%d visibleParts=%d watermark=%d", err, stats.Commits, stats.PartsWritten, parts, wm)
	if parts != 0 || wm != 0 {
		t.Fatal("failure changed manifest state")
	}
	db.abandon()
	next, err := openTestTable(dir, opts)
	auditOK(t, err)
	defer func() { auditOK(t, next.Close()) }()
	got, err := next.Query("s", 1, 1)
	auditOK(t, err)
	if len(got) != 1 || got[0].V != 1 {
		t.Fatal(got)
	}
	t.Logf("after replay: %v", got)
	if stats.Commits != 0 {
		t.Errorf("Commits=%d despite rejected first manifest write", stats.Commits)
	}
}

func auditStore(t *testing.T) *partStore {
	dir := t.TempDir()
	auditOK(t, os.Mkdir(filepath.Join(dir, "data"), 0755))
	st, err := openPartStore(dir, Options{})
	auditOK(t, err)
	st.kind = columncodec.Float64
	st.nextID.Store(1)
	t.Cleanup(func() { auditOK(t, st.close()) })
	return st
}
func auditSeal(t *testing.T, w *partWriter) *part {
	t.Helper()
	defer w.abort()
	auditOK(t, w.finish())
	p, err := w.seal()
	auditOK(t, err)
	return p
}
func TestAuditCopyStructuralDamage(t *testing.T) {
	st := auditStore(t)
	const n = 256
	ts, words := make([]int64, n), make([]uint64, n)
	for i := range ts {
		ts[i] = int64(i + 1)
		words[i] = math.Float64bits(float64(i))
	}
	data, err := columncodec.Encode(columncodec.Column{Kind: columncodec.Float64, Words: words}, columncodec.Options{Strategy: columncodec.Raw})
	auditOK(t, err)
	auditOK(t, columncodec.DecodeDenseWords(data, columncodec.Float64, make([]uint64, n)))
	w := st.newWriter(0, nil)
	w.addRawValues(7, ts, data[:len(data)-1])
	p := auditSeal(t, w)
	_, firstErr := p.read(7, 0, math.MaxInt64, nil, new(readBuf))
	if firstErr == nil {
		t.Fatal("truncated test column unexpectedly readable")
	}
	w = st.newWriter(0, nil)
	auditOK(t, w.g.AddWords(7, []int64{n + 1}, []uint64{0}))
	p2 := auditSeal(t, w)
	merged := st.newMergedWriter(0, nil, true)
	if err := mergeRows(merged, []*part{p, p2}, 0); err != nil {
		merged.abort()
		t.Logf("rejected in merge: %v", err)
		return
	}
	out := auditSeal(t, merged)
	_, lastErr := out.read(7, 0, math.MaxInt64, nil, new(readBuf))
	t.Logf("inputRead=%v outputRows=%d outputRead=%v", firstErr, out.rows, lastErr)
	if lastErr != nil {
		t.Errorf("merge sealed a part with unreadable values")
	}
}

func TestAuditOrder(t *testing.T) {
	st := auditStore(t)
	w := st.newWriter(0, nil)
	auditOK(t, w.g.AddWords(7, []int64{100, 110}, []uint64{1, 2}))
	if err := w.g.AddWords(7, []int64{10, 20}, []uint64{3, 4}); err != nil {
		w.abort()
		return
	}
	p := auditSeal(t, w)
	got, ok, err := p.latest(7, 0, new(readBuf))
	if err != nil {
		t.Logf("rejected on read: %v", err)
		return
	}
	t.Logf("latest=%d expected=110", got.Tms)
	if !ok || got.Tms != 110 {
		t.Errorf("wrong latest on accepted out-of-order runs")
	}
}

func TestAuditLossless(t *testing.T) {
	dir := t.TempDir()
	opts := Options{CompactFloats: true, MaxParts: 1, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	auditOK(t, err)
	defer db.abandon()
	const width = 1025
	pts := make([]Point, 2*width)
	for i := range pts {
		pts[i] = Point{"s", int64(i), math.Nextafter(float64(i-300)/100, math.Inf(1))}
	}
	write := func(batch []Point) {
		auditOK(t, db.WriteBatch(batch))
		auditOK(t, db.Flush())
		waitAsyncMerges(t, db, 10*time.Second)
		if db.PartCount() != 1 {
			t.Fatal(db.PartCount())
		}
	}
	check := func() {
		for _, window := range [][2]int{{0, len(pts) - 1}, {0, 0}, {62, 65}, {510, 513}, {1023, 1026}, {1535, 1537}, {2049, 2049}} {
			lo, hi := window[0], window[1]
			got, err := db.Query("s", int64(lo), int64(hi))
			auditOK(t, err)
			if len(got) != hi-lo+1 {
				t.Fatal(window, len(got))
			}
			for i, r := range got {
				if r.Tms != pts[lo+i].Timestamp || math.Float64bits(r.V) != math.Float64bits(pts[lo+i].Value) {
					t.Fatalf("at %d: %v vs %v", lo+i, r, pts[lo+i])
				}
			}
		}
		last, ok, err := db.QueryLatest("s")
		auditOK(t, err)
		if !ok || last.Tms != int64(len(pts)-1) || math.Float64bits(last.V) != math.Float64bits(pts[len(pts)-1].Value) {
			t.Fatal(last)
		}
	}
	write(pts[:width])
	write(pts[width:])
	check()
	bits := []uint64{1 << 63, 1, 0x7ff8000000003456, 0xfff0000000000000, 0x7ff0000000000000, 0x7fefffffffffffff, 0x7ff0000000000001}
	var corrections []Point
	for i, j := range []int{1024, 63, 511, 1025, 512, 1536, 2049} {
		pts[j].Value = math.Float64frombits(bits[i])
		corrections = append(corrections, pts[j])
	}
	write(corrections)
	check()
	auditOK(t, db.Close())
	opts.CompactFloats = false
	db, err = openTestTable(dir, opts)
	auditOK(t, err)
	defer func() { auditOK(t, db.Close()) }()
	check()
}

func TestAuditSealAfterReplay(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen_%t", reopen), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{MemtableBytes: 128, FlushInterval: -1}
			db, err := openTestTable(dir, opts)
			auditOK(t, err)
			defer db.abandon()
			auditOK(t, db.Write("s", 1, 1))
			auditOK(t, db.Sync())
			if reopen {
				db.abandon()
				db, err = openTestTable(dir, opts)
				auditOK(t, err)
			}
			defer func() { auditOK(t, db.Close()) }()
			auditOK(t, db.Write("s", 2, 2))
			auditOK(t, db.Sync())
			seals := db.Stats().Seals
			db.write.mu.Lock()
			activeBytes := db.write.active.Bytes
			db.write.mu.Unlock()
			got, err := db.Query("s", 1, 2)
			auditOK(t, err)
			if len(got) != 2 || got[0].V != 1 || got[1].V != 2 {
				t.Fatal(got)
			}
			t.Logf("sizeSeals=%d lastLogical=%d activeLogical=%d visible=%d", seals.Size, seals.LastLogicalBytes, activeBytes, len(got))
			if seals.Size != 1 {
				t.Errorf("seal timing differed from two live writes")
			}
		})
	}
}
