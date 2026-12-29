package engine

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wal"
)

// The cold table owns the first record of the oldest segment. A hot table can
// already have accepted another batch when admission reaches the hard limit.
func TestDatabaseWALPressureDrainsAcceptedWrites(t *testing.T) {
	opts := Options{WALBudgetBytes: 2048}
	segment, _, _ := databaseWALLimits(opts)
	w, err := wal.OpenShared(t.TempDir(), segment, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	target := make(chan uint32, 2)
	release := make(chan struct{})
	flushed := make(chan error, 2)
	var j *dbJournal
	j = newDBJournal(w, opts, func(table uint32) error {
		target <- table
		<-release
		err := j.checkpoint(table, 1)
		flushed <- err
		return err
	})
	var once sync.Once
	resume := func() { once.Do(func() { close(release) }) }
	defer func() {
		resume()
		if err := j.close(); err != nil {
			t.Error(err)
		}
	}()
	put := func(table uint32, size int) {
		t.Helper()
		if err := j.append([]wal.Record{{TableID: table, Schema: 1, Payload: make([]byte, size)}}); err != nil {
			t.Fatal(err)
		}
	}
	put(1, 512)
	put(2, 1800)
	select {
	case id := <-target:
		if id != 1 {
			t.Fatalf("targeted table %d, want oldest table 1", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no checkpoint requested")
	}
	admitted := make(chan error, 1)
	var pressure waitCounter
	go func() { admitted <- j.admitTracked(&pressure) }()
	deadline := time.Now().Add(5 * time.Second)
	for pressure.count.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("missing WAL pressure")
		}
		time.Sleep(time.Millisecond)
	}
	put(2, 32)
	if err := j.checkpoint(2, 3); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-admitted:
		t.Fatalf("admitted before cold checkpoint: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	resume()
	select {
	case err := <-flushed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint stalled")
	}
	select {
	case err := <-admitted:
		if err != nil {
			t.Fatalf("admission after durable checkpoint: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not wake blocked admission")
	}
	if pressure.elapsed.Load() <= 0 {
		t.Fatal("missing WAL wait duration")
	}
}

func TestDatabaseWALWaitingWriterReleasedOnFailureOrClose(t *testing.T) {
	for _, closing := range []bool{false, true} {
		name := "checkpoint failure"
		if closing {
			name = "database closing"
		}
		t.Run(name, func(t *testing.T) {
			opts := Options{WALBudgetBytes: 256}
			segment, _, _ := databaseWALLimits(opts)
			w, err := wal.OpenShared(t.TempDir(), segment, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			fault := errors.New("checkpoint I/O failed")
			started, release := make(chan struct{}), make(chan struct{})
			var signal, resume sync.Once
			unblock := func() { resume.Do(func() { close(release) }) }
			j := newDBJournal(w, opts, func(uint32) error {
				signal.Do(func() { close(started) })
				<-release
				if closing {
					return nil
				}
				return fault
			})
			defer func() {
				unblock()
				err := j.close()
				if closing && err != nil || !closing && !errors.Is(err, fault) {
					t.Errorf("close returned %v", err)
				}
			}()
			if err := j.append([]wal.Record{{TableID: 1, Schema: 1, Payload: make([]byte, 300)}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("targeted checkpoint did not start")
			}
			writer := make(chan error, 1)
			go func() { writer <- j.admit() }()
			want := fault
			if closing {
				want = ErrClosed
				go j.stopPressure()
			} else {
				unblock()
			}
			select {
			case err := <-writer:
				if !errors.Is(err, want) {
					t.Fatalf("admission = %v, want %v", err, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("writer stayed blocked")
			}
		})
	}
}
