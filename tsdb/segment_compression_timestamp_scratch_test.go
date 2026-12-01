package tsdb

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/mababaNiubi/variant"
)

// P0-3：表级共享 simple8b 工作区的正确性。
// 列编码器在刷段时借用同一个工作区，输出必须与各自持有工作区时逐字节一致，
// 且工作区复用不得改写已经产出的列输出。

func TestTimeEncoderScratchMatchesOwnWorkspace(t *testing.T) {
	base := int64(1_600_000_000_000_000_000)
	jitter := make([]int64, 64)
	cur := base
	for i := range jitter {
		cur += int64(3 + (i*7)%13)
		jitter[i] = cur
	}
	large := make([]int64, 40_000)
	cur = base
	for i := range large {
		cur += int64(1 + i%5)
		large[i] = cur
	}
	regular := make([]int64, 300)
	for i := range regular {
		regular[i] = base + int64(i)*int64(1_000_000)
	}

	cases := map[string][]int64{
		"single":    {base},
		"irregular": {base, base + 3, base + 11, base + 19, base + 37},
		"jitter":    jitter,
		"regular":   regular,
		"large":     large,
	}
	for name, ts := range cases {
		t.Run(name, func(t *testing.T) {
			own := newColumnTimeEncoder(columnEncoderInitCap)
			shared := newColumnTimeEncoder(columnEncoderInitCap)
			for _, v := range ts {
				own.Write(v)
				shared.Write(v)
			}
			want, err := own.Bytes()
			if err != nil {
				t.Fatalf("own Bytes: %v", err)
			}
			scratch := &timePackScratch{}
			got, err := shared.bytesWithScratch(scratch)
			if err != nil {
				t.Fatalf("scratch Bytes: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("scratch bytes differ:\n want %x\n  got %x", want, got)
			}
			dec := &TimeDecoder{}
			dec.Init(got)
			assertDecodeTimestamps(t, dec, ts)
		})
	}
}

func TestTimeEncoderScratchReuseKeepsPreviousOutput(t *testing.T) {
	scratch := &timePackScratch{}
	base := int64(1_600_000_000_000_000_000)

	first := newColumnTimeEncoder(8)
	for _, v := range []int64{base, base + 3, base + 11, base + 29} {
		first.Write(v)
	}
	firstBytes, err := first.bytesWithScratch(scratch)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	snapshot := append([]byte(nil), firstBytes...)

	second := newColumnTimeEncoder(8)
	for _, v := range []int64{base, base + 5, base + 17, base + 43, base + 89} {
		second.Write(v)
	}
	if _, err := second.bytesWithScratch(scratch); err != nil {
		t.Fatalf("second: %v", err)
	}
	if !bytes.Equal(firstBytes, snapshot) {
		t.Fatal("reusing the shared workspace mutated a previously produced block")
	}
	if scratch.packed == nil {
		t.Fatal("shared workspace was not created")
	}

	// 大块必须走一次性编码器，不得把保留工作区的缓冲撑大。
	packedBefore, err := scratch.packed.Bytes()
	if err != nil {
		t.Fatalf("scratch bytes: %v", err)
	}
	before := cap(packedBefore)
	big := make([]int64, maxRetainedScratchDeltas+1000)
	cur := base
	for i := range big {
		cur += int64(1 + i%7)
		big[i] = cur
	}
	enc := newColumnTimeEncoder(8)
	for _, v := range big {
		enc.Write(v)
	}
	if _, err := enc.bytesWithScratch(scratch); err != nil {
		t.Fatalf("large: %v", err)
	}
	packedAfter, err := scratch.packed.Bytes()
	if err != nil {
		t.Fatalf("scratch bytes after large block: %v", err)
	}
	if after := cap(packedAfter); after != before {
		t.Fatalf("shared workspace grew from %d to %d bytes for a large block", before, after)
	}
}

// 刷段后列不得保留自己的 simple8b 工作区；表级工作区被复用。
func TestFlushUsesSharedTimeScratch(t *testing.T) {
	dir := tempDir(t)
	cfg := contractConfig(dir, 1024) // 极小 WAL，保证刷段
	cfg.AsyncFlush = false
	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	base := contractBaseTime()
	for i := 0; i < 60; i++ {
		for tag := 0; tag < 3; tag++ {
			// 不规则间隔（delta 随 i 变化）：走 packed 而不是 RLE。
			ts := base + int64(i*7+(i*i)%5+tag*3)*contractStepNS
			if ok, err := db.Write("", fmt.Sprintf("tag%d", tag), ts, variant.New(float64(i))); err != nil || !ok {
				t.Fatalf("write: ok=%v err=%v", ok, err)
			}
		}
	}
	table, ok := db.ssTables.Load(DefaultTableName)
	if !ok {
		t.Fatal("table missing")
	}
	if err := table.batcher.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if table.segments.timeScratch.packed == nil {
		t.Fatal("shared time scratch was not used during flush")
	}
	table.tags.Meta.Range(func(_ string, code tagCode) bool {
		column := table.tags.columns[code-1]
		if column.tmsCompressor != nil && column.tmsCompressor.enc != nil {
			t.Fatalf("column %d retained its own simple8b workspace after flush", code)
		}
		return true
	})
}
