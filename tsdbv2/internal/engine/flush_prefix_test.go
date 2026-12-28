package engine

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestFlushWaitsOnlyForCapturedPrefix(t *testing.T) {
	db := budgetTestDB(t, Options{FlushInterval: -1})
	entered := make(chan int, 2)
	first, second := make(chan struct{}), make(chan struct{})
	var release1, release2 sync.Once
	resume1 := func() { release1.Do(func() { close(first) }) }
	resume2 := func() { release2.Do(func() { close(second) }) }
	defer resume1()
	defer resume2()
	stepNo := 0
	db.CommitHook = func(step CommitStep) error {
		if step == StepSealed {
			stepNo++
			entered <- stepNo
			if stepNo == 1 {
				<-first
			} else {
				<-second
			}
		}
		return nil
	}
	waitStep := func(n int) {
		t.Helper()
		select {
		case got := <-entered:
			if got != n {
				t.Fatal(got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("commit did not start", n)
		}
	}
	if err := db.Write("s", 1, 11); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Flush() }()
	waitStep(1)
	if err := db.Write("s", 2, 22); err != nil {
		t.Fatal(err)
	}
	if err := db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	db.write.mu.Lock()
	db.sealLocked(sealExplicit)
	db.write.mu.Unlock()
	select {
	case <-done:
		t.Fatal("acknowledged before commit")
	default:
	}
	resume1()
	waitStep(2)
	budgetTestResult(t, done, nil)
	if db.Stats().Commits != 1 {
		t.Fatal("unexpected commit count")
	}
	if rows, err := db.Query("s", 1, 2); err != nil || len(rows) != 2 || rows[1].V != 22 {
		t.Fatalf("overlapping read %v %v", rows, err)
	}
	resume2()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if s := db.Stats(); s.Commits != 2 || s.Seals.Explicit != 2 || s.Seals.Rows != 2 || s.Seals.SeriesSlots != 2 {
		t.Fatalf("extra seal or commit %+v", s)
	}
}

func TestFlushSharedTargetFailure(t *testing.T) {
	db := budgetTestDB(t, Options{FlushInterval: -1})
	failure := errors.New("commit failed")
	db.CommitHook = func(step CommitStep) error {
		if step == StepSealed {
			return failure
		}
		return nil
	}
	if err := db.Write("s", 1, 1); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 4)
	for range 4 {
		go func() { results <- db.Flush() }()
	}
	for range 4 {
		budgetTestResult(t, results, failure)
	}
	if db.Stats().Commits != 0 {
		t.Fatal("published after failure")
	}
}

func TestSealReasonAndCapacity(t *testing.T) {
	db := budgetTestDB(t, Options{FlushInterval: -1, MemtableBytes: 1})
	if err := db.Write("s", 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	s := db.Stats().Seals
	if s.Size != 1 || s.ReachedSize != 1 || s.LastLogicalBytes != 112 || s.LastCapacityBytes <= 0 || s.Rows != 1 || s.SeriesSlots != 1 {
		t.Fatalf("seal %+v", s)
	}
	db2 := budgetTestDB(t, Options{FlushInterval: -1})
	if err := db2.Write("s", 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := db2.owner.flushTableByID(db2.id); err != nil {
		t.Fatal(err)
	}
	if s := db2.Stats().Seals; s.WALPressure != 1 || s.Explicit != 0 {
		t.Fatalf("WAL seal %+v", s)
	}
}

func TestWriteBudgetRecheckAfterSettlement(t *testing.T) {
	opts := budgetTestOptions()
	opts.WriteBufferBytes = budgetTestBytes
	db := budgetTestDB(t, opts)
	// The second batch cannot fit until the first reservation settles. A
	// blocked ingest turn makes the transient pressure signal deterministic.
	entered, release := make(chan struct{}), make(chan struct{})
	var hold, allow sync.Once
	resume := func() { allow.Do(func() { close(release) }) }
	defer resume()
	db.ingest.mu.Lock()
	db.ingest.hook = func() { hold.Do(func() { close(entered); <-release }) }
	db.ingest.mu.Unlock()
	if err := db.WriteBatch(budgetTestBatch(0, budgetTestRows)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("ingest did not start")
	}
	done := make(chan error, 1)
	go func() { done <- db.WriteBatch(budgetTestBatch(budgetTestRows, budgetTestRows)) }()
	budgetTestWait(t, db)
	resume()
	budgetTestResult(t, done, nil)
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if s := db.Stats(); s.Seals.MemoryPressure != 0 || s.Commits != 1 || s.Seals.Rows != 2*budgetTestRows {
		t.Fatalf("stale pressure sealed a partial table: %+v", s)
	}
	budgetTestUsage(t, db)
}
