package tsdb

import (
	"bytes"
	"math"
	"runtime"
	"testing"
)

// P0-1a 回归：列时间编码器必须延迟创建 simple8b 工作区，且输出与 eager 版本逐字节一致。

func TestColumnTimeEncoderDefersSimple8b(t *testing.T) {
	enc := newColumnTimeEncoder(columnEncoderInitCap)
	if enc.enc != nil {
		t.Fatal("newColumnTimeEncoder allocated simple8b eagerly")
	}

	// RLE 路径（等间隔）不需要 packed 工作区。
	base := int64(1_600_000_000_000_000_000)
	regular := make([]int64, 10)
	for i := range regular {
		regular[i] = base + int64(i)*int64(1_000_000)
		enc.Write(regular[i])
	}
	b, err := enc.Bytes()
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if enc.enc != nil {
		t.Fatal("RLE encoding allocated simple8b")
	}
	dec := &TimeDecoder{}
	dec.Init(b)
	assertDecodeTimestamps(t, dec, regular)

	// Reset 之后仍保持惰性。
	enc.Reset()
	if enc.enc != nil {
		t.Fatal("Reset allocated simple8b")
	}

	// 不规则间隔走 packed 路径，此时才允许创建工作区。
	irregular := []int64{base, base + 3, base + 11, base + 19, base + 37}
	for _, ts := range irregular {
		enc.Write(ts)
	}
	b, err = enc.Bytes()
	if err != nil {
		t.Fatalf("Bytes packed: %v", err)
	}
	if enc.enc == nil {
		t.Fatal("packed encoding did not create the simple8b workspace")
	}
	dec = &TimeDecoder{}
	dec.Init(b)
	assertDecodeTimestamps(t, dec, irregular)
}

func TestColumnTimeEncoderMatchesEager(t *testing.T) {
	base := int64(1_600_000_000_000_000_000)
	regular := make([]int64, 257)
	for i := range regular {
		regular[i] = base + int64(i)*int64(10_000_000)
	}
	jitter := make([]int64, 64)
	cur := base
	for i := range jitter {
		cur += int64(3 + (i*7)%13)
		jitter[i] = cur
	}

	cases := map[string][]int64{
		"single":    {base},
		"two":       {base, base + 5},
		"irregular": {base, base + 3, base + 11, base + 19, base + 37},
		"regular":   regular,
		"jitter":    jitter,
		"raw":       {0, int64(simple8bMaxValueForTest) + 1, int64(simple8bMaxValueForTest) + 2},
	}

	for name, ts := range cases {
		t.Run(name, func(t *testing.T) {
			eager := NewTimeEncoder(columnEncoderInitCap)
			lazy := newColumnTimeEncoder(columnEncoderInitCap)
			for _, v := range ts {
				eager.Write(v)
				lazy.Write(v)
			}
			want, err := eager.Bytes()
			if err != nil {
				t.Fatalf("eager Bytes: %v", err)
			}
			got, err := lazy.Bytes()
			if err != nil {
				t.Fatalf("lazy Bytes: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("lazy bytes differ from eager:\n want %x\n  got %x", want, got)
			}
			dec := &TimeDecoder{}
			dec.Init(got)
			assertDecodeTimestamps(t, dec, ts)
		})
	}
}

// simple8bMaxValueForTest 是 simple8b 能编码的最大 delta。这里不直接依赖
// jwilder/simple8b 的常量，避免测试与实现细节耦合。
const simple8bMaxValueForTest = uint64(1)<<60 - 1

func TestColumnTimeEncoderSinglePointFrame(t *testing.T) {
	enc := newColumnTimeEncoder(8)
	enc.Write(12345)
	b, err := enc.Bytes()
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if len(b) != 9 {
		t.Fatalf("single-point frame length = %d, want 9", len(b))
	}
	if got := b[0] >> 4; got != byte(timeCompressedPackedSimple) {
		t.Fatalf("single-point encoding = %d, want packed(%d)", got, timeCompressedPackedSimple)
	}
	if enc.enc != nil {
		t.Fatal("single-point frame allocated simple8b")
	}
	dec := &TimeDecoder{}
	dec.Init(b)
	assertDecodeTimestamps(t, dec, []int64{12345})
}

// TestColumnTimeEncoderRawValue 覆盖 delta 超出 simple8b 上限时的 raw 回退，
// 确保惰性化没有改变回退判定。
// TestColumnTimeEncoderRetainedBytes 统计"仅创建、未编码"的每列时间编码器常驻字节。
// 惰性化之前每个编码器固定携带 simple8b（240×8B + 8B + 128B ≈ 2.0KiB，实测 2896B）；
// 惰性化后只保留 ts 切片与结构体本身。
//
// 用 TotalAlloc（单调递增）而不是 HeapAlloc（会被并发 GC/后台清理扰动）来度量：
// 该窗口内只有本测试在分配，差值即为这批编码器的分配字节。
func TestColumnTimeEncoderRetainedBytes(t *testing.T) {
	const n = 4000
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	encs := make([]*TimeEncoder, n)
	for i := range encs {
		encs[i] = newColumnTimeEncoder(columnEncoderInitCap)
	}
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(encs)

	per := float64(after.TotalAlloc-before.TotalAlloc) / float64(n)
	t.Logf("allocated per column time encoder = %.1f B", per)
	if per > 1024 {
		t.Fatalf("allocated %.1f B/encoder, want <= 1024 B (eager simple8b baseline was ~2896 B)", per)
	}
}

func TestColumnTimeEncoderRawValue(t *testing.T) {
	enc := newColumnTimeEncoder(8)
	// 三个点、两个不同的 delta，且首个 delta 超过 simple8b 上限：既不能 RLE
	// 也不能 packed，必须回退 raw。
	big := int64(math.MaxUint64>>4) + 1
	ts := []int64{0, big, big + 1}
	for _, v := range ts {
		enc.Write(v)
	}
	b, err := enc.Bytes()
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if got := b[0] >> 4; got != byte(timeUncompressed) {
		t.Fatalf("encoding = %d, want raw(%d)", got, timeUncompressed)
	}
	dec := &TimeDecoder{}
	dec.Init(b)
	assertDecodeTimestamps(t, dec, ts)
}
