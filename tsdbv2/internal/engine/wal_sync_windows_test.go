//go:build windows

package engine

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestWALSyncHandleUsesWriterIdentity(t *testing.T) {
	dir := t.TempDir()
	original, other := filepath.Join(dir, "original.wal"), filepath.Join(dir, "other.wal")
	if err := os.WriteFile(other, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	path, err := syscall.UTF16PtrFromString(original)
	if err != nil {
		t.Fatal(err)
	}
	h, err := syscall.CreateFile(path, syscall.GENERIC_WRITE, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE,
		nil, syscall.CREATE_NEW, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Name is just a label. Reopening it by path would sync a different WAL.
	writer := os.NewFile(uintptr(h), other)
	t.Cleanup(func() { _ = writer.Close() })
	if _, err := writer.WriteString("wal"); err != nil {
		t.Fatal(err)
	}
	f, err := openWALSyncHandle(writer)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	want, err := os.Stat(original)
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.Stat()
	if err != nil || !os.SameFile(want, got) {
		t.Fatalf("sync handle points outside the original file: %v, %v", got, err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if pos, err := writer.Seek(0, io.SeekCurrent); err != nil || pos != 3 {
		t.Fatalf("sync handle shared the append position: offset %d, error %v", pos, err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestWALSyncFallsBackForExclusiveWriter(t *testing.T) {
	name := filepath.Join(t.TempDir(), "exclusive.wal")
	path, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		t.Fatal(err)
	}
	h, err := syscall.CreateFile(path, syscall.GENERIC_WRITE, 0, nil, syscall.CREATE_NEW, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	writer := os.NewFile(uintptr(h), name)
	defer writer.Close()
	if _, err := writer.WriteString("wal"); err != nil {
		t.Fatal(err)
	}
	if extra, err := openWALSyncHandle(writer); err == nil {
		extra.Close()
		t.Fatal("unexpected second write handle for an exclusively opened file")
	}
	if err := syncActiveWAL(writer); err != nil {
		t.Fatalf("sync through the exclusive writer: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := syncActiveWAL(writer); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("sync through a closed writer: %v", err)
	}
}
