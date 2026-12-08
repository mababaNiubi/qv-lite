package wal

import "testing"

func TestManagedCheckpointReusesGroupBarrier(t *testing.T) {
	// Force the second table to rotate into a new unsynced directory entry.
	j, err := OpenShared(t.TempDir(), 1, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	put := func(id uint32) uint64 {
		r := []Record{{TableID: id, Schema: 1, Payload: []byte("point")}}
		if err := j.Append(r); err != nil {
			t.Fatal(err)
		}
		return r[0].LSN
	}
	a := put(1)
	if err = j.Sync(); err != nil {
		t.Fatal(err)
	}
	b := put(2)
	if err = j.SyncThrough(a); err != nil {
		t.Fatal(err)
	}
	if !j.log.dirty.Load() || j.log.syncedThrough != a || j.syncedDirEpoch == j.dirEpoch {
		t.Fatal("checkpoint unnecessarily synced another table's later segment")
	}
	if err = j.SyncThrough(b); err != nil {
		t.Fatal(err)
	}
	if j.log.syncedThrough != b || j.syncedDirEpoch != j.dirEpoch {
		t.Fatal("second checkpoint missed the new segment or directory")
	}
}
