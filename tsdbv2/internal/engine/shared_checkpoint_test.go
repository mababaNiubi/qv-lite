package engine

import (
	"fmt"
	"testing"
)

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
		if synced := j.DurableThrough(); mark == 0 || synced < mark {
			return fmt.Errorf("durable MANIFEST watermark %d exceeds WAL sync %d", mark, synced)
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
