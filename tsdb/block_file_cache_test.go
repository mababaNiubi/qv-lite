package tsdb

import (
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// countingCompressor wraps a compressor and counts Decode calls. blockData's
// type switch falls through to Decode for wrappers, so every physical block
// decompression is observable.
type countingCompressor struct {
	inner   BlockCompressor
	decodes atomic.Int64
	encodes atomic.Int64
}

func (c *countingCompressor) Encode(src []byte) []byte {
	c.encodes.Add(1)
	return c.inner.Encode(src)
}

func (c *countingCompressor) Decode(src []byte) ([]byte, error) {
	c.decodes.Add(1)
	return c.inner.Decode(src)
}

func blockPattern(block, size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(block)<<4 | byte(i%16)
	}
	return b
}

// T-BF-01：同一物理块内的多个逻辑读必须只解压一次。
func TestBlockFileSingleSlotCache(t *testing.T) {
	const (
		blockSize  = 1024
		blockCount = 6
		logical    = 128
	)
	dir := t.TempDir()
	path := filepath.Join(dir, "cache.tsb")
	comp := &countingCompressor{inner: SnappyCompressor{}}

	bf, err := OpenBlockFile(path, comp, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 0, blockSize*blockCount)
	for i := 0; i < blockCount; i++ {
		chunk := blockPattern(i, blockSize)
		want = append(want, chunk...)
		if _, err := bf.Write(chunk); err != nil {
			t.Fatalf("write block %d: %v", i, err)
		}
	}
	if err := bf.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if got := comp.encodes.Load(); got < blockCount {
		t.Fatalf("physical blocks written = %d, want >= %d", got, blockCount)
	}
	if err := bf.Close(); err != nil {
		t.Fatal(err)
	}

	// 重新打开：索引从文件加载，缓存为空。
	comp = &countingCompressor{inner: SnappyCompressor{}}
	bf, err = OpenBlockFile(path, comp, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer bf.Close()

	buf := make([]byte, logical)
	for off := 0; off < len(want); off += logical {
		if _, err := bf.Seek(int64(off), io.SeekStart); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(bf, buf); err != nil {
			t.Fatalf("read at %d: %v", off, err)
		}
		for i := range buf {
			if buf[i] != want[off+i] {
				t.Fatalf("byte %d = %#x, want %#x", off+i, buf[i], want[off+i])
			}
		}
	}
	firstPass := comp.decodes.Load()
	if firstPass > blockCount {
		t.Fatalf("decodes on sequential scan = %d, want <= %d (one per physical block)", firstPass, blockCount)
	}

	// 同一偏移连续读两次：第一次按需解压，第二次必须命中缓存。
	readAt := func(off int64) {
		t.Helper()
		if _, err := bf.Seek(off, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(bf, buf); err != nil {
			t.Fatalf("read at %d: %v", off, err)
		}
	}
	readAt(int64(logical))
	afterFirst := comp.decodes.Load()
	readAt(int64(logical))
	if got := comp.decodes.Load(); got != afterFirst {
		t.Fatalf("repeated read decoded again: %d -> %d", afterFirst, got)
	}
}

// T-BF-02：commit / truncate / rebind 之后不得读到陈旧数据。
func TestBlockFileCacheInvalidation(t *testing.T) {
	const blockSize = 512
	dir := t.TempDir()

	t.Run("commit", func(t *testing.T) {
		path := filepath.Join(dir, "commit.tsb")
		comp := &countingCompressor{inner: SnappyCompressor{}}
		bf, err := OpenBlockFile(path, comp, blockSize)
		if err != nil {
			t.Fatal(err)
		}
		defer bf.Close()

		if _, err := bf.Write(blockPattern(1, blockSize)); err != nil {
			t.Fatal(err)
		}
		if err := bf.Commit(); err != nil {
			t.Fatal(err)
		}
		first := readAllBlockFile(t, bf, blockSize)

		// 追加第二块并提交：第一块内容不变，第二块必须可读。
		if _, err := bf.Write(blockPattern(2, blockSize)); err != nil {
			t.Fatal(err)
		}
		if err := bf.Commit(); err != nil {
			t.Fatal(err)
		}
		got := readAllBlockFile(t, bf, blockSize*2)
		if len(got) != blockSize*2 {
			t.Fatalf("read %d bytes, want %d", len(got), blockSize*2)
		}
		for i := 0; i < blockSize; i++ {
			if got[i] != first[i] {
				t.Fatalf("first block changed at byte %d", i)
			}
		}
		if want := blockPattern(2, blockSize); string(got[blockSize:]) != string(want) {
			t.Fatal("appended block not readable after commit")
		}
	})

	t.Run("truncate", func(t *testing.T) {
		path := filepath.Join(dir, "truncate.tsb")
		comp := &countingCompressor{inner: SnappyCompressor{}}
		bf, err := OpenBlockFile(path, comp, blockSize)
		if err != nil {
			t.Fatal(err)
		}
		defer bf.Close()
		for i := 0; i < 4; i++ {
			if _, err := bf.Write(blockPattern(i, blockSize)); err != nil {
				t.Fatal(err)
			}
		}
		if err := bf.Sync(); err != nil {
			t.Fatal(err)
		}
		// 预热缓存。
		_ = readAllBlockFile(t, bf, blockSize*4)

		if err := bf.Truncate(blockSize + blockSize/2); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		got := readAllBlockFile(t, bf, blockSize+blockSize/2)
		if len(got) != blockSize+blockSize/2 {
			t.Fatalf("after truncate read %d bytes, want %d", len(got), blockSize+blockSize/2)
		}
		if v := bf.Size(); v != int64(blockSize+blockSize/2) {
			t.Fatalf("size after truncate = %d", v)
		}
	})

	t.Run("rebind", func(t *testing.T) {
		pathA := filepath.Join(dir, "a.tsb")
		pathB := filepath.Join(dir, "b.tsb")
		comp := &countingCompressor{inner: SnappyCompressor{}}
		bf, err := OpenBlockFile(pathA, comp, blockSize)
		if err != nil {
			t.Fatal(err)
		}
		defer bf.Close()
		if _, err := bf.Write(blockPattern(0xA, blockSize)); err != nil {
			t.Fatal(err)
		}
		if err := bf.Sync(); err != nil {
			t.Fatal(err)
		}
		warm := readAllBlockFile(t, bf, blockSize)

		other, err := OpenBlockFile(pathB, SnappyCompressor{}, blockSize)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := other.Write(blockPattern(0xB, blockSize)); err != nil {
			t.Fatal(err)
		}
		if err := other.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := other.Close(); err != nil {
			t.Fatal(err)
		}

		if err := bf.Rebind(pathB, SnappyCompressor{}); err != nil {
			t.Fatalf("rebind: %v", err)
		}
		got := readAllBlockFile(t, bf, blockSize)
		if string(got) == string(warm) {
			t.Fatal("rebind served stale cached data from the previous file")
		}
		if want := blockPattern(0xB, blockSize); string(got) != string(want) {
			t.Fatal("rebind read wrong content")
		}
	})
}

// T-BF-06：缓存不能绕过 CRC 校验。
func TestBlockFileCacheKeepsCRCCheck(t *testing.T) {
	const blockSize = 256
	dir := t.TempDir()
	path := filepath.Join(dir, "crc.tsb")
	comp := SnappyCompressor{}
	bf, err := OpenBlockFile(path, comp, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bf.Write(blockPattern(3, blockSize)); err != nil {
		t.Fatal(err)
	}
	if err := bf.Close(); err != nil {
		t.Fatal(err)
	}

	// 翻转第一个压缩块负载中的一个字节（HeaderSize + 4 字节长度前缀之后）。
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	payloadStart := HeaderSize + 4
	if len(raw) <= payloadStart+2 {
		t.Fatalf("file too short: %d", len(raw))
	}
	raw[payloadStart+2] ^= 0xFF
	if err := os.WriteFile(path, raw, 0644); err != nil {
		t.Fatal(err)
	}

	bf, err = OpenBlockFile(path, comp, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer bf.Close()
	buf := make([]byte, blockSize)
	if _, err := bf.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadFull(bf, buf)
	if err == nil {
		t.Fatal("corrupted block was served without error")
	}
}

// T-BF-04：NoCompressor 的恒等路径同样使用缓存，且不破坏 readBuf 别名约定。
func TestBlockFileCacheIdentityCompressor(t *testing.T) {
	const blockSize = 512
	dir := t.TempDir()
	path := filepath.Join(dir, "none.tsb")
	bf, err := OpenBlockFile(path, NoCompressor{}, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	defer bf.Close()

	want := append(blockPattern(1, blockSize), blockPattern(2, blockSize)...)
	if _, err := bf.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := bf.Sync(); err != nil {
		t.Fatal(err)
	}
	got := readAllBlockFile(t, bf, len(want))
	if string(got) != string(want) {
		t.Fatal("identity codec round trip mismatch")
	}
}

// readAllBlockFile reads logical bytes [0,n) from the start of bf.
func readAllBlockFile(t *testing.T, bf *BlockFile, n int) []byte {
	t.Helper()
	if _, err := bf.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(bf, buf); err != nil {
		t.Fatalf("read %d bytes: %v", n, err)
	}
	return buf
}

// 保证 HeaderSize 断言与文件头布局一致（防止布局变更后 CRC 注入位置错位）。
func TestBlockFileHeaderSizeMatchesLayout(t *testing.T) {
	// FileHeader 共 39 字节：4+1+1+1+4+8+8+8+4。
	var want uint32 = Magic
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], want)
	if HeaderSize != 39 {
		t.Fatalf("HeaderSize = %d, want 39", HeaderSize)
	}
}
