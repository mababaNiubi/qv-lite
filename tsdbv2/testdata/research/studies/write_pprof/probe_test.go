package engine

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	httppprof "net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

const writeProfileRows = 20_000_000
const writeProfileEpoch = 1704067200 * int64(time.Second)

type writeProfileCase struct {
	tags, writers, batch int
	budget               int64
	maxParts             int
	late, field, shared  bool
}

var writeProfileCases = map[string]writeProfileCase{
	"dense":         {tags: 16, writers: 1, batch: 512},
	"dense-small":   {tags: 16, writers: 1, batch: 32},
	"dense-late":    {tags: 16, writers: 1, batch: 512, late: true},
	"high":          {tags: 250_000, writers: 1, batch: 512},
	"high-no-merge": {tags: 250_000, writers: 1, batch: 512, maxParts: 64},
	"high-large":    {tags: 250_000, writers: 1, batch: 8192},
	"high-budget":   {tags: 250_000, writers: 1, batch: 512, budget: 64 << 20},
	"high-writers":  {tags: 250_000, writers: 4, batch: 512},
	"shared":        {tags: 6250, writers: 4, batch: 512, shared: true},
	"field":         {writers: 1, batch: 512, field: true},
}

type writeProfileCheck struct {
	table int
	tag   string
	ts    int64
	word  uint64
	value variant.Variant
}

type writeProfileInput struct {
	tags   []string
	feed   func() error
	checks []writeProfileCheck
}

type writeProfileTable struct {
	Stats
	Reservation  WriteBufferStats
	SealWaitNS   int64
	BlockedSeals int
	CommitNS     int64
	SortNS       int64
}

type writeProfileResult struct {
	Points, Series, Writers, Batch, Checks int
	FeedNS, FlushNS, SyncNS, ProcessCPUNS  int64
	AllocBytes, AllocObjects               uint64
	GCs                                    uint32
	Tables                                 []writeProfileTable
}

// Profile calls Done from its sampling wait, after StartCPUProfile succeeds.
// Signal at that point and cancel the request when the final Sync returns.
type writeProfileWindow struct {
	context.Context
	once  sync.Once
	ready chan struct{}
}

func (w *writeProfileWindow) Done() <-chan struct{} {
	w.once.Do(func() { close(w.ready) })
	return w.Context.Done()
}

func startWriteProfile(mux *http.ServeMux) (func(string) error, error) {
	ctx, cancel := context.WithCancel(context.Background())
	window := &writeProfileWindow{Context: ctx, ready: make(chan struct{})}
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		r := httptest.NewRequest("GET", "/debug/pprof/profile?seconds=1800", nil)
		mux.ServeHTTP(rec, r.WithContext(window))
		close(done)
	}()
	select {
	case <-window.ready:
	case <-done:
		cancel()
		return nil, fmt.Errorf("start profile: %s", rec.Body.String())
	}
	return func(path string) error {
		cancel()
		<-done
		return saveWriteProfile(rec, path)
	}, nil
}

func saveWriteProfile(rec *httptest.ResponseRecorder, path string) error {
	if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
		return fmt.Errorf("profile %s: HTTP %d: %s", filepath.Base(path), rec.Code, rec.Body.String())
	}
	return os.WriteFile(path, rec.Body.Bytes(), 0644)
}

func writeProfileTime(round int) int64 {
	return writeProfileEpoch + int64(round)*int64(time.Millisecond)
}

func writeProfileValue(id, round int) float64 {
	return float64((round/4+id*13)%32749-16000) / 100
}

func writeProfileTyped(which, id, round int) variant.Variant {
	switch which {
	case 1:
		return variant.NewInt64(int64((round/4 + id) % 4096))
	case 2:
		return variant.NewBool((round/32+id)%9 == 0)
	default:
		return variant.NewString([]string{"idle", "heating", "ready", "cooling"}[(round/24+id)%4])
	}
}

func profileFixtures(t *testing.T, cfg writeProfileCase, tables []*DB, valueTables []ValueTable, panel string) *writeProfileInput {
	t.Helper()
	input := &writeProfileInput{}
	if cfg.field {
		f, err := os.Open(panel)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		r := bufio.NewReaderSize(f, 1<<20)
		var header struct {
			Magic [4]byte
			Tags  uint32
			Rows  uint64
		}
		if err := binary.Read(r, binary.LittleEndian, &header); err != nil || string(header.Magic[:]) != "PAN1" || header.Rows != writeProfileRows {
			t.Fatalf("unexpected field panel %+v: %v", header, err)
		}
		for range header.Tags {
			var n uint16
			if err := binary.Read(r, binary.LittleEndian, &n); err != nil {
				t.Fatal(err)
			}
			tag := make([]byte, n)
			if _, err := io.ReadFull(r, tag); err != nil {
				t.Fatal(err)
			}
			input.tags = append(input.tags, string(tag))
		}
		batch := make([]Point, cfg.batch)
		buf := make([]byte, 20*cfg.batch)
		input.checks = make([]writeProfileCheck, 0, 129)
		input.feed = func() error {
			for pos := 0; pos < writeProfileRows; pos += cfg.batch {
				n := min(cfg.batch, writeProfileRows-pos)
				if _, err := io.ReadFull(r, buf[:20*n]); err != nil {
					return err
				}
				for i := range n {
					cell := buf[20*i:]
					ts := int64(binary.LittleEndian.Uint64(cell))
					id := binary.LittleEndian.Uint32(cell[8:])
					word := binary.LittleEndian.Uint64(cell[12:])
					batch[i] = Point{input.tags[id], ts, math.Float64frombits(word)}
					if (pos+i)%(writeProfileRows/128) == 0 {
						input.checks = append(input.checks, writeProfileCheck{tag: input.tags[id], ts: ts, word: word})
					}
				}
				if err := tables[0].WriteBatch(batch[:n]); err != nil {
					return err
				}
			}
			return nil
		}
		return input
	}
	for id := range cfg.tags {
		input.tags = append(input.tags, fmt.Sprintf("sensor/%06d", id))
	}
	rounds := writeProfileRows / (len(input.tags) * len(tables))
	for table := range tables {
		for id := 0; id < len(input.tags); id += max(1, len(input.tags)/64) {
			for _, round := range []int{0, rounds / 2, rounds - 1} {
				c := writeProfileCheck{table: table, tag: input.tags[id], ts: writeProfileTime(round)}
				if table == 0 {
					c.word = math.Float64bits(writeProfileValue(id, round))
				} else {
					c.value = writeProfileTyped(table, id, round)
				}
				input.checks = append(input.checks, c)
			}
		}
	}
	input.feed = func() error {
		results := make(chan error, cfg.writers)
		for writer := range cfg.writers {
			go func() {
				table := 0
				first, end := writer*cfg.tags/cfg.writers, (writer+1)*cfg.tags/cfg.writers
				if cfg.shared {
					table, first, end = writer, 0, cfg.tags
				}
				if table == 0 {
					results <- feedWriteProfileFloat(tables[table], input.tags, cfg, first, end, rounds)
				} else {
					results <- feedWriteProfileValues(valueTables[table], input.tags, cfg.batch, table, rounds)
				}
			}()
		}
		var first error
		for range cfg.writers {
			if err := <-results; first == nil {
				first = err
			}
		}
		return first
	}
	return input
}

// Pack across polling rounds so 16 series still submit full batches.
func feedWriteProfileFloat(db *DB, tags []string, cfg writeProfileCase, first, end, rounds int) error {
	batch := make([]Point, 0, cfg.batch)
	for k := range rounds {
		round := k
		// Exchange one adjacent pair every 64 rounds. Values and timestamps
		// remain identical to the ordered input.
		if cfg.late && (k%64 == 62 && k+1 < rounds || k%64 == 63) {
			round = k ^ 1
		}
		ts := writeProfileTime(round)
		for id := first; id < end; id++ {
			batch = append(batch, Point{tags[id], ts, writeProfileValue(id, round)})
			if len(batch) == cfg.batch {
				if err := db.WriteBatch(batch); err != nil {
					return err
				}
				batch = batch[:0]
			}
		}
	}
	return db.WriteBatch(batch)
}

func feedWriteProfileValues(db ValueTable, tags []string, width, kind, rounds int) error {
	batch := make([]ValuePoint, 0, width)
	for round := range rounds {
		ts := writeProfileTime(round)
		for id, tag := range tags {
			batch = append(batch, ValuePoint{tag, ts, writeProfileTyped(kind, id, round)})
			if len(batch) == width {
				if err := db.WriteBatch(batch); err != nil {
					return err
				}
				batch = batch[:0]
			}
		}
	}
	return db.WriteBatch(batch)
}

func openWriteProfileTables(t *testing.T, dir string, opts Options, managed, create bool) (tables []*DB, values []ValueTable, closeAll func() error) {
	t.Helper()
	if !managed {
		db, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		return []*DB{db}, nil, db.Close
	}
	store, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var db *Database
	if create {
		db, err = store.CreateDatabase("plant")
	} else {
		db, err = store.Database("plant")
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []TableKind{FloatKind, IntKind, BoolKind, StringKind} {
		if create {
			if _, err := db.CreateTable(string(kind), kind); err != nil {
				t.Fatal(err)
			}
		}
		engine, err := db.table(string(kind), kind)
		if err != nil {
			t.Fatal(err)
		}
		v, err := db.Table(string(kind))
		if err != nil {
			t.Fatal(err)
		}
		tables, values = append(tables, engine), append(values, v)
	}
	return tables, values, store.Close
}

func runWriteProfilePhase(tables []*DB, operation func(*DB) error) error {
	var wg sync.WaitGroup
	results := make([]error, len(tables))
	for i, table := range tables {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = operation(table)
		}()
	}
	wg.Wait()
	return errors.Join(results...)
}

func TestLargeWriteHTTPProfile(t *testing.T) {
	job := os.Getenv("QV_WRITE_PROFILE_JOB")
	if job == "" {
		t.Skip("use capture.py")
	}
	cfg, ok := writeProfileCases[os.Getenv("QV_WRITE_PROFILE_CASE")]
	if !ok {
		t.Fatal("unknown write profile case")
	}
	opts := Options{Sync: Synced, FlushInterval: -1, WriteBufferBytes: cfg.budget, MaxParts: cfg.maxParts}
	if cfg.field {
		opts.PartitionInterval = 31 * 24 * time.Hour
	}
	dir := filepath.Join(t.TempDir(), "db")
	tables, values, closeAll := openWriteProfileTables(t, dir, opts, cfg.shared, true)
	t.Cleanup(func() { _ = closeAll() })
	input := profileFixtures(t, cfg, tables, values, os.Getenv("QV_WRITE_PROFILE_PANEL"))
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/profile", httppprof.Profile)
	for _, name := range []string{"allocs", "block", "mutex"} {
		mux.Handle("/debug/pprof/"+name, httppprof.Handler(name))
	}
	runtime.GC()
	capture := os.Getenv("QV_WRITE_PROFILE_TIMING_ONLY") == ""
	stopProfile := func(string) error { return nil }
	if capture {
		var err error
		stopProfile, err = startWriteProfile(mux)
		if err != nil {
			t.Fatal(err)
		}
		runtime.SetBlockProfileRate(1_000_000)
		runtime.SetMutexProfileFraction(16)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	wall, cpu := time.Now(), cpuNanos()
	err := input.feed()
	feed := time.Now()
	if err == nil {
		err = runWriteProfilePhase(tables, (*DB).Flush)
	}
	flush := time.Now()
	if err == nil {
		err = runWriteProfilePhase(tables, (*DB).Sync)
	}
	end := time.Now()
	cpu = cpuNanos() - cpu
	if runtime.GOOS != "windows" {
		cpu = 0
	}
	runtime.ReadMemStats(&after)
	runtime.SetBlockProfileRate(0)
	runtime.SetMutexProfileFraction(0)
	if stopErr := stopProfile(filepath.Join(job, "cpu.pprof")); err == nil {
		err = stopErr
	}
	if err != nil {
		t.Fatal(err)
	}
	if capture {
		for _, name := range []string{"allocs", "block", "mutex"} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest("GET", "/debug/pprof/"+name, nil))
			if err := saveWriteProfile(rec, filepath.Join(job, name+".pprof")); err != nil {
				t.Fatal(err)
			}
		}
	}
	result := writeProfileResult{
		Points: writeProfileRows, Series: len(input.tags) * len(tables), Writers: cfg.writers, Batch: cfg.batch, Checks: len(input.checks),
		FeedNS: feed.Sub(wall).Nanoseconds(), FlushNS: flush.Sub(feed).Nanoseconds(), SyncNS: end.Sub(flush).Nanoseconds(), ProcessCPUNS: cpu,
		AllocBytes: after.TotalAlloc - before.TotalAlloc, AllocObjects: after.Mallocs - before.Mallocs, GCs: after.NumGC - before.NumGC,
	}
	for _, db := range tables {
		f := &db.flush.timing
		f.mu.Lock()
		s := writeProfileTable{Stats: db.Stats(), Reservation: db.WriteBufferStats(), SealWaitNS: f.sealWait.total, BlockedSeals: f.sealWait.n, CommitNS: f.commit.total, SortNS: f.sort.total}
		f.mu.Unlock()
		if db.shared == nil && db.man.currentWatermark() != db.write.seq {
			t.Fatal("incomplete standalone checkpoint")
		}
		result.Tables = append(result.Tables, s)
	}
	t.Logf("points=%d feed=%.3fs flush=%.3fs sync=%.3fs cpu=%.3fs", result.Points, float64(result.FeedNS)/1e9, float64(result.FlushNS)/1e9, float64(result.SyncNS)/1e9, float64(result.ProcessCPUNS)/1e9)
	if err := closeAll(); err != nil {
		t.Fatal(err)
	}
	reopened, typed, closeRead := openWriteProfileTables(t, dir, opts, cfg.shared, false)
	defer closeRead()
	for _, check := range input.checks {
		if check.table == 0 {
			got, err := reopened[0].Query(check.tag, check.ts, check.ts)
			if err != nil || len(got) != 1 || got[0].Tms != check.ts || math.Float64bits(got[0].V) != check.word {
				t.Fatalf("float check %s %d: %+v, %v", check.tag, check.ts, got, err)
			}
		} else {
			got, err := typed[check.table].Query(check.tag, check.ts, check.ts)
			if err != nil || len(got) != 1 || got[0].Tms != check.ts || got[0].Value.Type() != check.value.Type() || got[0].Value.AsString() != check.value.AsString() {
				t.Fatalf("typed check %s %d: %+v, %v", check.tag, check.ts, got, err)
			}
		}
	}
	payload, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(job, "result.json"), append(payload, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
}
