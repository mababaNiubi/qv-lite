package archive

import (
	"bytes"
	"os"
	"testing"
)

func TestArchiveSpillCopiesAndReleasesStagingFile(t *testing.T) {
	dir := t.TempDir()
	img := newImage(dir)
	t.Cleanup(func() { _ = img.Close() })
	payload := bytes.Repeat([]byte{0x85}, imageMemoryLimit)
	if _, err := img.Write(payload); err != nil {
		t.Fatal(err)
	}
	if img.spill == nil || img.buf != nil {
		t.Fatal("large extent kept its payload in memory")
	}
	tmp := img.spill.Name()
	ref := Ref{ID: 3, Partition: 7}
	store := New(dir, 1, 0)
	defer store.Close()
	span, err := store.Append(ref, img, false, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("staging file still present", err)
	}
	onDisk, err := os.ReadFile(span.Path())
	if err != nil || !bytes.Equal(onDisk[:HeaderSize], encodeArchiveHeader(ref, int64(len(payload)))) || !bytes.Equal(onDisk[HeaderSize:], payload) {
		t.Fatal("spilled extent changed", err)
	}
}
