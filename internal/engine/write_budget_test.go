package engine

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/internal/memtable"
	"github.com/mababaNiubi/qv-lite/internal/wal"
)

const budgetTestBytes = 512 << 10
const budgetTestRows = 512

func budgetTestOptions() Options {
	return Options{WriteBufferBytes: budgetTestBytes, ingestBlockRows: budgetTestRows, FlushInterval: -1, Sync: Synced}
}

// 按准入公式留出一批的空间，再留半批已结算槽位，使下一批必须等待。
func pressureTestOptions() Options {
	opts := budgetTestOptions()
	opts.WriteBufferBytes = pressureLimit(0)
	return opts
}

// held 为允许同时保留的完整内存表数。用真实的首点结算，比固定预算更能适应槽位变化。
func pressureLimit(held int64) int64 {
	for limit := int64(64 << 10); limit <= budgetTestBytes; limit += 4096 {
		b, _ := newWriteBufferBudget(limit)
		if b.maxBatchRows < budgetTestRows {
			continue
		}
		m := memtable.New(b.slotLimit)
		m.BeginBlock()
		for i := range budgetTestRows {
			m.Append(&memtable.Series{ID: uint32(i)}, memtable.Row{}, false)
		}
		m.Publish()
		charge := m.Settle()
		need := b.workspace + b.estimateBlockNeed(budgetTestRows, budgetTestRows, true, false)
		if limit >= need+held*charge+charge/2 && limit < need+(held+1)*charge {
			return limit
		}
	}
	panic("cannot construct backpressure fixture")
}

func budgetTestBatch(first, n int) []Point {
	p := make([]Point, n)
	for i := range p {
		id := first + i
		p[i] = Point{Tag: fmt.Sprintf("meter-%06d", id), Timestamp: 1, Value: float64(id)}
	}
	return p
}

func budgetTestDB(t *testing.T, opts Options) *Table {
	t.Helper()
	db, err := openTestTable(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func budgetTestWait(t *testing.T, db *Table) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for db.WriteBufferStats().Waiting == 0 {
		if time.Now().After(deadline) {
			t.Fatal("batch did not reach write-buffer backpressure")
		}
		runtime.Gosched()
	}
	if db.Stats().Write.MemoryWaits == 0 {
		t.Fatal("missing write memory pressure")
	}
}

func budgetTestResult(t *testing.T, result <-chan error, want error) {
	t.Helper()
	select {
	case err := <-result:
		if !errors.Is(err, want) {
			t.Fatalf("write returned %v, want %v", err, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write did not resume")
	}
}

func budgetTestUsage(t *testing.T, db *Table) WriteBufferStats {
	t.Helper()
	s := db.WriteBufferStats()
	if s.Peak > s.Limit || s.Used > s.Limit {
		t.Fatalf("write-buffer limit exceeded: %+v", s)
	}
	return s
}

func TestWriteBufferBudgetSettlesInlineRowsWithTheirSlots(t *testing.T) {
	opts := budgetTestOptions()
	opts.WriteBufferBytes = 8 << 20
	db := budgetTestDB(t, opts)
	const tags = 2048
	publish := func(round int) {
		t.Helper()
		for begin := 0; begin < tags; begin += budgetTestRows {
			rows := budgetTestBatch(begin, budgetTestRows)
			for i := range rows {
				rows[i].Timestamp = int64(round + 1)
			}
			if err := db.WriteBatch(rows); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
	}
	publish(0)
	m := db.write.active
	first := m.Reserved()
	slots, _ := m.Allocation()
	if first < slots || first > slots+tags*64 {
		t.Fatalf("first rows: settled %d B for %d B of allocated slots", first, slots)
	}
	publish(1)
	second := m.Reserved()
	if second-first < tags*memtable.SmallBytes {
		t.Fatalf("small row blocks charged %d", second-first)
	}
	for round := 2; round < 4; round++ {
		publish(round)
	}
	if db.write.active != m || m.Reserved() != second {
		t.Fatalf("small rows charged again: second=%d four=%d", second, m.Reserved())
	}
	publish(4)
	minPromoted := int64(tags) * 8 * int64(unsafe.Sizeof(row{}))
	if delta := m.Reserved() - second; delta < minPromoted {
		t.Fatalf("row array promotion retained at least %d B, charged %d B", minPromoted, delta)
	}
	budgetTestUsage(t, db)
}

func TestWriteBufferBudgetAccountsForEarlierRowArrays(t *testing.T) {
	db := budgetTestDB(t, budgetTestOptions())
	var held [][]row
	var backingBytes int64
	for begin, end := 0, memtable.SmallRows+1; end <= 129; end = 2*(end-1) + 1 {
		for i := begin; i < end; i++ {
			if err := db.Write("tag", int64(i), float64(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
		rows, _, _, _, ok := db.write.active.Lookup(0, true)
		if !ok || len(rows) != end {
			t.Fatalf("expected %d rows, got %d", end, len(rows))
		}
		held = append(held, rows)
		backingBytes += int64(2*(end-1)) * int64(unsafe.Sizeof(row{}))
		slots, allocation := db.write.active.Allocation()
		if allocation-slots < backingBytes {
			t.Fatalf("after %d rows, charge %d omits earlier arrays totaling %d B", end, allocation, backingBytes)
		}
		begin = end
	}
	for _, rows := range held {
		for i, point := range rows {
			if point != floatRow(int64(i), float64(i)) {
				t.Fatalf("earlier published rows changed at %d", i)
			}
		}
	}
	budgetTestUsage(t, db)
}

func TestWriteBufferBudgetDrainsOnSlowCommit(t *testing.T) {
	db := budgetTestDB(t, pressureTestOptions())
	started, allow := make(chan struct{}), make(chan struct{})
	var startOnce, allowOnce sync.Once
	unblock := func() { allowOnce.Do(func() { close(allow) }) }
	defer unblock()
	db.CommitHook = func(step CommitStep) error {
		if step == StepSealed {
			startOnce.Do(func() { close(started) })
			<-allow
		}
		return nil
	}
	if err := db.WriteBatch(budgetTestBatch(0, budgetTestRows)); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- db.WriteBatch(budgetTestBatch(budgetTestRows, budgetTestRows)) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("budget pressure did not start draining the first batch")
	}
	budgetTestWait(t, db)
	budgetTestUsage(t, db)
	if db.series.resolve("meter-000512") != nil {
		t.Fatal("blocked batch registered its tag before admission")
	}
	unblock()
	budgetTestResult(t, result, nil)
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{0, budgetTestRows, 2*budgetTestRows - 1} {
		r, found, err := db.QueryLatest(fmt.Sprintf("meter-%06d", id))
		if err != nil || !found || r.V != float64(id) {
			t.Fatalf("latest %d: %+v %t %v", id, r, found, err)
		}
	}
	budgetTestUsage(t, db)
}

func TestWriteBufferBudgetWaitsForLastSnapshot(t *testing.T) {
	db := budgetTestDB(t, pressureTestOptions())
	if err := db.WriteBatch(budgetTestBatch(0, budgetTestRows)); err != nil {
		t.Fatal(err)
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	first, last := db.acquire(), db.acquire()
	defer func() {
		if first != nil {
			db.release(first)
		}
		if last != nil {
			db.release(last)
		}
	}()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	held := budgetTestUsage(t, db)
	result := make(chan error, 1)
	go func() { result <- db.WriteBatch(budgetTestBatch(budgetTestRows, budgetTestRows)) }()
	budgetTestWait(t, db)
	db.release(first)
	first = nil
	if s := budgetTestUsage(t, db); s.Used != held.Used || s.Waiting == 0 {
		t.Fatalf("first reader released the shared buffers: held=%+v now=%+v", held, s)
	}
	rows, err := db.query(last, 0, 1, 1)
	if err != nil || len(rows) != 1 || rows[0].V != 0 {
		t.Fatalf("old snapshot returned %v, %v", rows, err)
	}
	db.release(last)
	last = nil
	budgetTestResult(t, result, nil)
}

func TestWriteBufferBudgetLetsInFlightCommitReleaseCredit(t *testing.T) {
	opts := budgetTestOptions()
	opts.WriteBufferBytes = pressureLimit(1)
	db := budgetTestDB(t, opts)
	entered, proceed := make(chan struct{}), make(chan struct{})
	var once, allow sync.Once
	release := func() { allow.Do(func() { close(proceed) }) }
	defer release()
	db.CommitHook = func(step CommitStep) error {
		if step == StepSealed {
			once.Do(func() { close(entered) })
			<-proceed
		}
		return nil
	}
	if err := db.WriteBatch(budgetTestBatch(0, budgetTestRows)); err != nil {
		t.Fatal(err)
	}
	flushed := make(chan error, 1)
	go func() { flushed <- db.Flush() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first commit did not start")
	}
	if err := db.WriteBatch(budgetTestBatch(budgetTestRows, budgetTestRows)); err != nil {
		t.Fatal(err)
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	db.sealForWritePressure()
	snapshot := db.acquire()
	got := len(snapshot.sealed)
	db.release(snapshot)
	if got != 1 {
		t.Fatalf("pressure sealed a second table while the first was still committing: %d sealed", got)
	}
	result := make(chan error, 1)
	go func() { result <- db.WriteBatch(budgetTestBatch(2*budgetTestRows, budgetTestRows)) }()
	budgetTestWait(t, db)
	release()
	budgetTestResult(t, flushed, nil)
	budgetTestResult(t, result, nil)
	budgetTestUsage(t, db)
}

func TestWriteBufferBudgetDrainsWALDuringRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := budgetTestOptions()
	seed := opts
	seed.WriteBufferBytes = 0
	db, err := openTestTable(dir, seed)
	if err != nil {
		t.Fatal(err)
	}
	const batchCount = 12
	for i := range batchCount {
		if err := db.WriteBatch(budgetTestBatch(i*budgetTestRows, budgetTestRows)); err != nil {
			db.abandon()
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		db.abandon()
		t.Fatal(err)
	}
	db.abandon()
	for range 2 {
		db, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		if db.PartCount() == 0 || db.write.active.Rows == batchCount*budgetTestRows {
			_ = db.Close()
			t.Fatal("recovery did not drain old WAL within the write-buffer budget")
		}
		budgetTestUsage(t, db)
		for id := range batchCount * budgetTestRows {
			row, found, err := db.QueryLatest(fmt.Sprintf("meter-%06d", id))
			if err != nil || !found || row.V != float64(id) {
				_ = db.Close()
				t.Fatalf("recovered %d: %+v %t %v", id, row, found, err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWriteBufferBudgetWakesOnCloseOrCommitFailure(t *testing.T) {
	diskErr := errors.New("injected commit I/O failure")
	for _, closeTable := range []bool{false, true} {
		t.Run(fmt.Sprint("close=", closeTable), func(t *testing.T) {
			db := budgetTestDB(t, pressureTestOptions())
			allow := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(allow) }) }
			defer release()
			db.CommitHook = func(step CommitStep) error {
				if step == StepSealed {
					<-allow
					if !closeTable {
						return diskErr
					}
				}
				return nil
			}
			if err := db.WriteBatch(budgetTestBatch(0, budgetTestRows)); err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() { result <- db.WriteBatch(budgetTestBatch(budgetTestRows, budgetTestRows)) }()
			budgetTestWait(t, db)
			closing := make(chan error, 1)
			if closeTable {
				go func() { closing <- db.Close() }()
				budgetTestResult(t, result, ErrClosed)
			} else {
				release()
				budgetTestResult(t, result, diskErr)
				go func() { closing <- db.Close() }()
			}
			release()
			var want error
			if !closeTable {
				want = diskErr
			}
			budgetTestResult(t, closing, want)
			if got := budgetTestUsage(t, db).Used; got != 0 {
				t.Fatalf("closed table retained %d bytes of budget", got)
			}
		})
	}
}

func TestWriteBufferBudgetRejectsOversizedBatchAndPreservesLargeWAL(t *testing.T) {
	dir := t.TempDir()
	opts := budgetTestOptions()
	rows := budgetTestBatch(0, 2*budgetTestRows)
	open := func(options Options) *Table {
		t.Helper()
		db, err := openTestTable(dir, options)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open(opts)
	if err := db.WriteBatch(rows); !errors.Is(err, ErrWriteBatchTooLarge) {
		_ = db.Close()
		t.Fatalf("large batch: %v", err)
	}
	if db.series.count() != 0 {
		_ = db.Close()
		t.Fatal("oversized batch registered tags")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	unbounded := opts
	unbounded.WriteBufferBytes = 0
	db = open(unbounded)
	if err := db.WriteBatch(rows); err != nil {
		db.abandon()
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		db.abandon()
		t.Fatal(err)
	}
	log := filepath.Join(testWALDir(dir), wal.SegmentName(1))
	db.abandon()
	before, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	if db, err := openTestTable(dir, opts); !errors.Is(err, ErrWALFrameTooLarge) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("unfittable WAL frame: %v", err)
	}
	after, err := os.ReadFile(log)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("unfittable WAL was modified: %v", err)
	}
	db = open(unbounded)
	defer db.Close()
	if p, ok, err := db.QueryLatest(rows[len(rows)-1].Tag); err != nil || !ok || p.V != float64(len(rows)-1) {
		t.Fatalf("larger budget retry: %+v %t %v", p, ok, err)
	}
}

func TestReplayBudgetCountsAllFramesInOneRecord(t *testing.T) {
	db := budgetTestDB(t, budgetTestOptions())
	limit := db.write.budget.maxBatchRows
	var f frameBuilder
	var payload []byte
	for _, n := range []int{limit, 1} {
		f.reset(1, n)
		for i := 0; i < n; i++ {
			f.add(0, 1, false, 0, 2)
		}
		payload = f.finishBlockFrame(payload, 0)
	}
	if _, err := db.replayRows(payload); !errors.Is(err, ErrWALFrameTooLarge) {
		t.Fatalf("replayed partial record: %v", err)
	}
}
