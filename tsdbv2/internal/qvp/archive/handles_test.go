package archive

import (
	"io"
	"os"
	"testing"
)

func TestArchiveHandleEviction(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 1, 0)
	defer store.Close()
	const partitions = 70
	for id := range uint64(partitions) {
		img := store.NewImage()
		_, err := img.Write([]byte{byte(id)})
		if err == nil {
			_, err = store.Append(Ref{ID: id, Partition: id}, img, false, false)
		}
		_ = img.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	handles := &store.handles
	open := func(slots []archiveHandle) int {
		n := 0
		for i := range slots {
			if slots[i].f != nil {
				n++
			}
		}
		return n
	}
	if r, w := open(handles.readers[:]), open(handles.writers[:]); r != 0 || w != len(handles.writers) {
		t.Fatalf("append opened %d reader and %d writer handles", r, w)
	}
	for id := int64(partitions - 1); id >= 0; id-- {
		ref := Ref{ID: uint64(id), Partition: uint64(id)}
		span, ok := store.Lookup(ref)
		if !ok {
			t.Fatalf("partition %d is missing", id)
		}
		got, err := io.ReadAll(span.Reader())
		if err != nil || len(got) != 1 || got[0] != byte(id) {
			t.Fatalf("partition %d after eviction: %v, %v", id, got, err)
		}
	}
	if r := open(handles.readers[:]); r != len(handles.readers) {
		t.Fatalf("reads used %d handles, want %d", r, len(handles.readers))
	}
	for id := range uint64(partitions) {
		if err := store.Retire(Ref{ID: id, Partition: id}); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 || open(handles.readers[:])+open(handles.writers[:]) != 0 {
		t.Fatalf("retirement kept files or handles: %v, %v", entries, err)
	}
}
