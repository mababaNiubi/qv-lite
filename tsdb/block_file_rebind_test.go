package tsdb

import (
	"io"
	"path/filepath"
	"testing"
	"time"
)

// TestBlockFileRebind 覆盖同一个 BlockFile 实例切换底层文件的路径。
//
// 回归：Rebind 持有 b.mu 之后又调用会再次 b.mu.Lock() 的 loadAndRecover，
// 而 sync.RWMutex 不可重入 —— 查询在多个段之间复用 reader 时会永久死锁。
func TestBlockFileRebind(t *testing.T) {
	dir := t.TempDir()
	const blockSize = 256
	writeSegment := func(name string, payload []byte) string {
		path := filepath.Join(dir, name)
		bf, err := OpenBlockFile(path, SnappyCompressor{}, blockSize)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		if _, err := bf.Write(payload); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		if err := bf.Close(); err != nil {
			t.Fatalf("close %s: %v", name, err)
		}
		return path
	}

	payloadA := make([]byte, blockSize)
	for i := range payloadA {
		payloadA[i] = byte(i)
	}
	payloadB := make([]byte, blockSize*2)
	for i := range payloadB {
		payloadB[i] = byte(0x80 | i%64)
	}
	pathA := writeSegment("a.tsb", payloadA)
	pathB := writeSegment("b.tsb", payloadB)

	bf, err := OpenBlockFile(pathA, SnappyCompressor{}, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	// Do not defer Close: if Rebind regresses into a deadlock, Close would hang
	// the test goroutine as well.
	rebound := make(chan error, 1)
	go func() { rebound <- bf.Rebind(pathB, SnappyCompressor{}) }()
	select {
	case err := <-rebound:
		if err != nil {
			t.Fatalf("rebind: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Rebind deadlocked (b.mu is not reentrant)")
	}

	got := readReboundFile(t, bf, len(payloadB))
	for i := range payloadB {
		if got[i] != payloadB[i] {
			t.Fatalf("byte %d = %#x, want %#x", i, got[i], payloadB[i])
		}
	}
	if fmtSize := bf.Size(); fmtSize != int64(len(payloadB)) {
		t.Fatalf("size after rebind = %d, want %d", fmtSize, len(payloadB))
	}
	if err := bf.Close(); err != nil {
		t.Fatal(err)
	}
}

func readReboundFile(t *testing.T, bf *BlockFile, n int) []byte {
	t.Helper()
	if _, err := bf.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(bf, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	return buf
}
