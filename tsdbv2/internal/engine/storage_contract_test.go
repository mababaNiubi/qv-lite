package engine

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

func contractOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestStorageWALWorkspace(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared_%t", prepared), func(t *testing.T) {
			const budget = 64 << 10
			dir := t.TempDir()
			opts := Options{WriteBufferBytes: budget, FlushInterval: -1}
			db, err := openTestTable(dir, opts)
			contractOK(t, err)
			defer db.abandon()
			tag := strings.Repeat("a", 96<<10)
			if prepared {
				tags := make([]string, 8192)
				for i := range tags {
					tags[i] = fmt.Sprintf("s%07d", i)
				}
				_, err := db.PrepareTags(tags)
				contractOK(t, err)
				tag = tags[len(tags)-1]
			}
			db.ingest.mu.Lock()
			db.ingest.timing = true
			db.ingest.mu.Unlock()
			contractOK(t, db.Write(tag, 1, 1))
			contractOK(t, db.Sync())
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
			contractOK(t, err)
			defer func() { contractOK(t, next.Close()) }()
			got, err := next.Query(tag, 1, 1)
			contractOK(t, err)
			if len(got) != 1 || got[0].V != 1 {
				t.Fatal(got)
			}
			t.Logf("replay rows=%d budget=%+v", len(got), next.WriteBufferStats())
			if written > budget || written > stats.Peak || written > next.WriteBufferStats().Peak {
				t.Errorf("one WAL payload exceeds the whole table budget by %d B", written-budget)
			}
		})
	}
}

type contractManifest struct {
	manifestFile
	failure error
}

func (f contractManifest) Write([]byte) (int, error) { return 0, f.failure }
func TestStorageRejectedCommit(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Sync: Synced, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	contractOK(t, err)
	defer db.abandon()
	denied := errors.New("injected manifest failure")
	db.man.mu.Lock()
	db.man.f = contractManifest{db.man.f, denied}
	db.man.mu.Unlock()
	contractOK(t, db.Write("s", 1, 1))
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
	contractOK(t, err)
	defer func() { contractOK(t, next.Close()) }()
	got, err := next.Query("s", 1, 1)
	contractOK(t, err)
	if len(got) != 1 || got[0].V != 1 {
		t.Fatal(got)
	}
	t.Logf("after replay: %v", got)
	if m := stats.Memtables; m.Sealed != 1 || m.SealedBytes == 0 || m.Retained != 0 {
		t.Errorf("rejected flush lost sealed memory: %+v", m)
	}
	if stats.Commits != 0 || stats.PartsWritten != 0 || stats.PartBytes != 0 {
		t.Errorf("Commits=%d despite rejected first manifest write", stats.Commits)
	}
}

func contractStore(t *testing.T) *partStore {
	dir := t.TempDir()
	contractOK(t, os.Mkdir(filepath.Join(dir, "data"), 0755))
	st, err := openPartStore(dir, Options{})
	contractOK(t, err)
	st.kind = columncodec.Float64
	st.nextID.Store(1)
	t.Cleanup(func() { contractOK(t, st.close()) })
	return st
}
func contractSeal(t *testing.T, w *partWriter) *part {
	t.Helper()
	defer w.abort()
	contractOK(t, w.finish())
	p, err := w.seal()
	contractOK(t, err)
	return p
}
func TestStorageCopyStructuralDamage(t *testing.T) {
	st := contractStore(t)
	const n = 256
	ts, words := make([]int64, n), make([]uint64, n)
	for i := range ts {
		ts[i] = int64(i + 1)
		words[i] = math.Float64bits(float64(i))
	}
	data, err := columncodec.Encode(columncodec.Column{Kind: columncodec.Float64, Words: words}, columncodec.Options{Strategy: columncodec.Raw})
	contractOK(t, err)
	contractOK(t, columncodec.DecodeDenseWords(data, columncodec.Float64, make([]uint64, n)))
	w := st.newWriter(0, nil)
	w.addRawValues(7, ts, data[:len(data)-1])
	p := contractSeal(t, w)
	_, firstErr := p.read(7, 0, math.MaxInt64, nil, new(readBuf))
	if firstErr == nil {
		t.Fatal("truncated test column unexpectedly readable")
	}
	w = st.newWriter(0, nil)
	contractOK(t, w.g.AddWords(7, []int64{n + 1}, []uint64{0}))
	p2 := contractSeal(t, w)
	merged := st.newMergedWriter(0, nil, true)
	defer merged.abort()
	if err := mergeRows(merged, []*part{p, p2}, 0); !errors.Is(err, errCorrupt) {
		t.Fatalf("unreadable column passed merge validation: %v", err)
	}
}

func TestStorageOrder(t *testing.T) {
	st := contractStore(t)
	w := st.newWriter(0, nil)
	defer w.abort()
	contractOK(t, w.g.AddWords(7, []int64{100, 110}, []uint64{1, 2}))
	if err := w.g.AddWords(7, []int64{10, 20}, []uint64{3, 4}); err == nil {
		t.Fatal("accepted out-of-order runs")
	}
	w.closeGroup()
	contractOK(t, w.g.AddWords(7, []int64{10, 20}, []uint64{3, 4}))
	contractOK(t, w.g.AddWords(8, []int64{120}, []uint64{5}))
	if !errors.Is(w.finish(), errCorrupt) {
		t.Fatal("accepted out-of-order SID across mixed groups")
	}
}

func TestStorageSealAfterReplay(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen_%t", reopen), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{MemtableBytes: 128, FlushInterval: -1}
			db, err := openTestTable(dir, opts)
			contractOK(t, err)
			defer db.abandon()
			contractOK(t, db.Write("s", 1, 1))
			contractOK(t, db.Sync())
			if reopen {
				db.abandon()
				db, err = openTestTable(dir, opts)
				contractOK(t, err)
			}
			defer func() { contractOK(t, db.Close()) }()
			contractOK(t, db.Write("s", 2, 2))
			contractOK(t, db.Sync())
			seals := db.Stats().Seals
			db.write.mu.Lock()
			activeBytes := db.write.active.Bytes
			db.write.mu.Unlock()
			got, err := db.Query("s", 1, 2)
			contractOK(t, err)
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

// An old or unbudgeted writer can put many declarations in one LSN.
func TestStorageLegacyDeclarations(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	contractOK(t, err)
	defer db.abandon()
	tags := make([]string, 4096)
	for i := range tags {
		tags[i] = fmt.Sprintf("sensor-%d", i)
	}
	tags[1] = strings.Repeat("z", 96<<10)
	_, err = db.PrepareTags(tags)
	contractOK(t, err)
	contractOK(t, db.Write(tags[len(tags)-1], 1, 42))
	contractOK(t, db.Sync())
	db.abandon()
	opts.WriteBufferBytes = 64 << 10
	db, err = openTestTable(dir, opts)
	contractOK(t, err)
	defer db.abandon()
	if db.series.count() != len(tags) || db.series.resolve(tags[1]) == nil {
		t.Fatal("missing restored names")
	}
	contractOK(t, db.Write(tags[1], 2, 43))
	contractOK(t, db.Close())
	db, err = openTestTable(dir, opts)
	contractOK(t, err)
	defer func() { contractOK(t, db.Close()) }()
	for i, tag := range []string{tags[len(tags)-1], tags[1]} {
		got, ok, err := db.QueryLatest(tag)
		if err != nil || !ok || got.V != float64(42+i) {
			t.Fatal(ok, err, got)
		}
	}
}
