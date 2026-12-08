package engine

import (
	"fmt"
	"testing"
)

func TestManagedCheckpointReusesGroupBarrier(t *testing.T) {
	// Force the second table to rotate into a new unsynced directory entry.
	j, err := openSharedWAL(t.TempDir(), 1, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	put := func(id uint32) uint64 {
		r := []sharedRecord{{TableID: id, Schema: 1, Payload: []byte("point")}}
		if err := j.append(r); err != nil {
			t.Fatal(err)
		}
		return r[0].LSN
	}
	a := put(1)
	if err = j.sync(); err != nil {
		t.Fatal(err)
	}
	b := put(2)
	if err = j.syncThrough(a); err != nil {
		t.Fatal(err)
	}
	if !j.log.dirty.Load() || j.log.syncedThrough != a || j.syncedDirEpoch == j.dirEpoch {
		t.Fatal("checkpoint unnecessarily synced another table's later segment")
	}
	if err = j.syncThrough(b); err != nil {
		t.Fatal(err)
	}
	if j.log.syncedThrough != b || j.syncedDirEpoch != j.dirEpoch {
		t.Fatal("second checkpoint missed the new segment or directory")
	}
}

// Recovery checks every persisted table watermark against the database WAL
// tail. Even in SyncOff the tail and its directory entry must outlive a
// committed watermark; data files alone cannot reconstruct shared LSN order.
func TestManagedManifestCannotPassDurableWAL(t *testing.T) {
	s, err := OpenStore(t.TempDir(), Options{Sync: SyncOff, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	d, err := s.CreateDatabase("site")
	if err != nil {
		t.Fatal(err)
	}
	handle, err := d.CreateFloatTable("sensor", 0)
	if err != nil {
		t.Fatal(err)
	}
	table := d.open[d.registry.entries["sensor"].ID]
	j := d.journal.wal
	table.CommitHook = func(step CommitStep) error {
		if step != StepManifestCommitted {
			return nil
		}
		mark := table.man.currentWatermark()
		j.barrier.Lock()
		defer j.barrier.Unlock()
		j.mu.Lock()
		epoch := j.dirEpoch
		j.mu.Unlock()
		j.log.mu.Lock()
		synced := j.log.syncedThrough
		j.log.mu.Unlock()
		if mark == 0 || synced < mark || j.syncedDirEpoch != epoch {
			return fmt.Errorf("durable MANIFEST watermark %d exceeds WAL sync %d or directory sync %d/%d", mark, synced, j.syncedDirEpoch, epoch)
		}
		return nil
	}
	if err := handle.Write("room-1", 1, 23); err != nil {
		t.Fatal(err)
	}
	if err := handle.Flush(); err != nil {
		t.Fatal(err)
	}
}
