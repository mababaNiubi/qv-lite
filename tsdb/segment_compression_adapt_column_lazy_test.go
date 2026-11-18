package tsdb

import (
	"io"
	"runtime"
	"testing"

	"github.com/mababaNiubi/variant"
)

// P0-1b 回归：自适应列编码器的结构体 schema 三切片必须按需创建；标量 tag 永不分配，
// 且结构体路径的行为与输出不变。

func TestAdaptColumnEncoderSchemaIsLazy(t *testing.T) {
	enc := NewAdaptColumnEncoder(2, columnEncoderInitCap)
	if cap(enc.columnOrder) != 0 || cap(enc.columnEncoders) != 0 || cap(enc.columnTypes) != 0 {
		t.Fatalf("schema preallocated: order=%d encoders=%d types=%d",
			cap(enc.columnOrder), cap(enc.columnEncoders), cap(enc.columnTypes))
	}

	// 标量路径：写 8 个 float，不应创建任何 schema 切片。
	for i := 0; i < 8; i++ {
		if !enc.Write(variant.New(float64(i) + 0.5)) {
			t.Fatalf("scalar write %d rejected", i)
		}
	}
	data, err := enc.Bytes()
	if err != nil {
		t.Fatalf("scalar Bytes: %v", err)
	}
	if cap(enc.columnOrder) != 0 {
		t.Fatalf("scalar path allocated schema: cap=%d", cap(enc.columnOrder))
	}
	dec := &AdaptColumnDecoder{}
	dec.SetBytes(data)
	if err := dec.Error(); err != nil {
		t.Fatalf("decode scalar: %v", err)
	}
	n := 0
	for dec.Next() {
		v := dec.Read()
		if n < 8 {
			f, _ := v.AsFloat64()
			if f != float64(n)+0.5 {
				t.Fatalf("scalar row %d = %v, want %v", n, f, float64(n)+0.5)
			}
		}
		n++
	}
	// 标量解码器可能多吐一个尾部值（既有行为，见 TestAdaptColumnEncoder_NonStructFloat），
	// 这里只要求至少覆盖写入的 8 行且前 8 行值正确。
	if n < 8 {
		t.Fatalf("decoded %d rows, want >= 8", n)
	}
	if err := dec.Error(); err != nil && err != io.EOF {
		t.Fatalf("decode scalar tail: %v", err)
	}

	// 结构体路径：schema 在首次写入时创建并保持可用。
	enc.Reset()
	rows := []variant.Variant{
		variant.New(map[string]interface{}{"temp": 21.5, "hum": 40, "ok": true}),
		variant.New(map[string]interface{}{"temp": 22.5, "hum": 41, "ok": false}),
	}
	for i, v := range rows {
		if !enc.Write(v) {
			t.Fatalf("struct write %d rejected", i)
		}
	}
	if len(enc.columnOrder) != 3 {
		t.Fatalf("schema columns = %d, want 3", len(enc.columnOrder))
	}
	data, err = enc.Bytes()
	if err != nil {
		t.Fatalf("struct Bytes: %v", err)
	}
	dec = &AdaptColumnDecoder{}
	dec.SetBytes(data)
	if err := dec.Error(); err != nil {
		t.Fatalf("decode struct: %v", err)
	}
	got := 0
	for dec.Next() {
		if !rows[got].IsEqual(dec.Read()) {
			t.Fatalf("struct row %d mismatch", got)
		}
		got++
	}
	if got != len(rows) {
		t.Fatalf("decoded %d struct rows, want %d", got, len(rows))
	}

	// Reset 后 schema 保持容量复用（不清空底层数组，只截断长度）。
	enc.Reset()
	if len(enc.columnOrder) != 0 || len(enc.columnEncoders) != 0 || len(enc.columnTypes) != 0 {
		t.Fatalf("Reset did not truncate schema slices")
	}
}

// TestAdaptColumnEncoderAllocatedBytes 统计"仅创建"的每列自适应编码器分配字节。
// 惰性化前固定预分配 schema 三切片；2026-09-11 审计实测从 816.7B 降到 684.7B。
func TestAdaptColumnEncoderAllocatedBytes(t *testing.T) {
	const n = 4000
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	encs := make([]*AdaptColumnEncoder, n)
	for i := range encs {
		encs[i] = NewAdaptColumnEncoder(2, columnEncoderInitCap)
	}
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(encs)

	per := float64(after.TotalAlloc-before.TotalAlloc) / float64(n)
	t.Logf("allocated per adaptive column encoder = %.1f B", per)
	if per > 780 {
		t.Fatalf("allocated %.1f B/encoder, want <= 780 B (eager schema baseline was ~817 B)", per)
	}
}
