package archive

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestDirectWriterSmallAndLargeRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"small_in_memory", 1024},
		{"exact_threshold", directWriteBufSize - HeaderSize},
		{"large_streamed", directWriteBufSize*2 + 137},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			store := New(dir, 16, 0)
			defer store.Close()

			ref := Ref{ID: 7, Partition: 3}
			dw := store.NewDirectWriter(ref)
			defer dw.Close()

			payload := make([]byte, tc.size)
			for i := range payload {
				payload[i] = byte(i*31 + 7)
			}
			// 先写占位头，再分多次小块写入，最后 PatchHeader 回填。
			const bodyHdr = 16
			if _, err := dw.Write(make([]byte, bodyHdr)); err != nil {
				t.Fatal(err)
			}
			for off := bodyHdr; off < len(payload); {
				end := min(off+12345, len(payload))
				if _, err := dw.Write(payload[off:end]); err != nil {
					t.Fatal(err)
				}
				off = end
			}
			if err := dw.PatchHeader(payload[:bodyHdr]); err != nil {
				t.Fatal(err)
			}
			// 未 Commit 前不得提前登记进 Store。
			if _, ok := store.Lookup(ref); ok {
				t.Fatal("DirectWriter registered extent before Commit")
			}

			span, err := dw.Commit(true, true)
			if err != nil {
				t.Fatal(err)
			}
			// Commit 后 Close 必须是空操作，绝不能删除已提交文件。
			if err := dw.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(span.Path()); err != nil {
				t.Fatalf("committed file disappeared after Close: %v", err)
			}

			got := make([]byte, len(payload))
			if _, err := span.Reader().ReadAt(got, 0); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatal("round-trip payload mismatch")
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}

			// 验证重开 Discover / Reconcile / Retire 完整闭环。
			reopened := New(dir, 16, 0)
			defer reopened.Close()
			live := map[Ref]struct{}{ref: {}}
			if err := reopened.Discover(live); err != nil {
				t.Fatal(err)
			}
			if err := reopened.Reconcile(live); err != nil {
				t.Fatal(err)
			}
			rspan, ok := reopened.Lookup(ref)
			if !ok {
				t.Fatal("reopened store lost committed direct-written extent")
			}
			got2 := make([]byte, len(payload))
			if _, err := rspan.Reader().ReadAt(got2, 0); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got2, payload) {
				t.Fatal("reopened payload mismatch")
			}
			if err := reopened.Retire(ref); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(span.Path()); !os.IsNotExist(err) {
				t.Fatalf("retired file still exists: %v", err)
			}
		})
	}
}

func TestDirectWriterAbortAndCommittedClose(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 16, 0)
	defer store.Close()

	// 1. <= 256 KiB 未提交放弃：零建文件、不耗 serial。
	small := store.NewDirectWriter(Ref{ID: 1, Partition: 0})
	if _, err := small.Write(bytes.Repeat([]byte("a"), 80)); err != nil {
		t.Fatal(err)
	}
	if err := small.Close(); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("small abort left files: %v %v", entries, err)
	}
	if store.serial != 0 {
		t.Fatalf("small abort consumed serial: %d", store.serial)
	}

	// 2. > 256 KiB 未提交放弃：必须删除临时新文件，不进 Store 索引。
	large := store.NewDirectWriter(Ref{ID: 2, Partition: 0})
	if _, err := large.Write(bytes.Repeat([]byte("b"), directWriteBufSize+100)); err != nil {
		t.Fatal(err)
	}
	path := large.file.path
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected spilled direct file: %v", err)
	}
	if err := large.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("large abort did not remove file: %v", err)
	}
	if _, ok := store.Lookup(Ref{ID: 2, Partition: 0}); ok {
		t.Fatal("aborted extent visible in store")
	}

	// 3. PatchHeader 越界拒绝。
	bad := store.NewDirectWriter(Ref{ID: 3, Partition: 0})
	defer bad.Close()
	if err := bad.PatchHeader(make([]byte, 16)); err != io.ErrShortWrite {
		t.Fatalf("expected ErrShortWrite, got %v", err)
	}
}

func TestDirectWriterPowerLossStates(t *testing.T) {
	dir := t.TempDir()
	store := New(dir, 16, 0)
	defer store.Close()

	writeCommitted := func(ref Ref, b byte) string {
		t.Helper()
		dw := store.NewDirectWriter(ref)
		payload := bytes.Repeat([]byte{b}, directWriteBufSize+64)
		if _, err := dw.Write(payload); err != nil {
			t.Fatal(err)
		}
		span, err := dw.Commit(true, true)
		if err != nil {
			t.Fatal(err)
		}
		return span.Path()
	}

	oldRef := Ref{ID: 1, Partition: 0}
	newRef := Ref{ID: 2, Partition: 0}
	oldPath := writeCommitted(oldRef, 0x11)
	newPath := writeCommitted(newRef, 0x22)

	// 模拟两类未提交掉电现场：
	// (a) 写到一半、QVA1 封套尚未回填（全零头）；
	partialPath := filepath.Join(dir, Name(0, 99))
	if err := os.WriteFile(partialPath, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	// (b) 写完且封套校验合法，但尚未写入 MANIFEST。
	uncommittedRef := Ref{ID: 3, Partition: 0}
	uncommittedBody := bytes.Repeat([]byte{0x33}, 128)
	uncommittedHdr := encodeArchiveHeader(uncommittedRef, int64(len(uncommittedBody)))
	uncommittedPath := filepath.Join(dir, Name(0, 100))
	if err := os.WriteFile(uncommittedPath, append(uncommittedHdr, uncommittedBody...), 0o644); err != nil {
		t.Fatal(err)
	}
	// (c) MANIFEST 已提交 newRef（不再包含 oldRef），但 oldPath 尚未删除就掉电。
	live := map[Ref]struct{}{newRef: {}}
	reopened := New(dir, 16, 0)
	defer reopened.Close()
	if err := reopened.Discover(live); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Reconcile(live); err != nil {
		t.Fatal(err)
	}
	for _, gone := range []string{oldPath, partialPath, uncommittedPath} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("power-loss orphan %s was not cleaned up: %v", gone, err)
		}
	}
	if _, err := os.Stat(newPath); err != nil {
		t.Fatalf("live file %s missing: %v", newPath, err)
	}
	span, ok := reopened.Lookup(newRef)
	if !ok {
		t.Fatal("live extent missing after reconcile")
	}
	got := make([]byte, 16)
	if _, err := span.Reader().ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte{0x22}, 16)) {
		t.Fatalf("corrupted live payload: %x", got)
	}
	// 确保目录中只剩下 newPath 且文件大小与封套一致。
	st, err := os.Stat(newPath)
	if err != nil {
		t.Fatal(err)
	}
	var raw [HeaderSize]byte
	fd, err := os.Open(newPath)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	if _, err := fd.ReadAt(raw[:], 0); err != nil {
		t.Fatal(err)
	}
	if int64(binary.LittleEndian.Uint64(raw[4:]))+HeaderSize != st.Size() {
		t.Fatalf("envelope size mismatch: file=%d", st.Size())
	}

	// 验证 activate=false 不会覆盖已有分区活跃追加目标。
	s2 := New(t.TempDir(), 16, 0)
	defer s2.Close()
	dw1 := s2.NewDirectWriter(Ref{ID: 10, Partition: 5})
	if _, err := dw1.Write(bytes.Repeat([]byte{1}, 64)); err != nil {
		t.Fatal(err)
	}
	sp1, err := dw1.Commit(true, true)
	if err != nil {
		t.Fatal(err)
	}
	dw2 := s2.NewDirectWriter(Ref{ID: 11, Partition: 5})
	if _, err := dw2.Write(bytes.Repeat([]byte{2}, 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := dw2.Commit(true, false); err != nil {
		t.Fatal(err)
	}
	if s2.active[5] == nil || s2.active[5].path != sp1.Path() {
		t.Fatalf("activate=false overwrote active archive: got=%v want=%s", s2.active[5], sp1.Path())
	}
}
