package columncodec

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func TestExactFrameTickBoundaries(t *testing.T) {
	scale2 := math.Pow10(2)
	scale0 := 1.0
	cases := []struct {
		name  string
		word  uint64
		scale float64
		wantQ int64
		want  bool
	}{
		{"zero", 0, scale2, 0, true},
		{"neg_zero", 1 << 63, scale2, 0, false},
		{"nan", math.Float64bits(math.NaN()), scale2, 0, false},
		{"pos_inf", math.Float64bits(math.Inf(1)), scale2, 0, false},
		{"neg_inf", math.Float64bits(math.Inf(-1)), scale2, 0, false},
		{"pos_decimal", math.Float64bits(123.45), scale2, 12345, true},
		{"neg_decimal", math.Float64bits(-987.65), scale2, -98765, true},
		{"half_minus_ulp", math.Float64bits(math.Nextafter(0.5, 0)), scale0, 0, false},
		{"neg_half_plus_ulp", math.Float64bits(math.Nextafter(-0.5, 0)), scale0, 0, false},
		{"pow52_plus_1", math.Float64bits(0x1p52 + 1), scale0, (1 << 52) + 1, true},
		{"pow52_minus_1", math.Float64bits(0x1p52 - 1), scale0, (1 << 52) - 1, true},
		{"neg_pow52_minus_1", math.Float64bits(-0x1p52 - 1), scale0, -(1 << 52) - 1, true},
		{"at_bound_pos", math.Float64bits(0x1p62), scale0, 0, false},
		{"at_bound_neg", math.Float64bits(-0x1p62), scale0, 0, false},
		{"below_bound_pos", math.Float64bits(math.Nextafter(0x1p62, 0)), scale0, int64(math.Nextafter(0x1p62, 0)), true},
		{"above_bound_neg", math.Float64bits(math.Nextafter(-0x1p62, 0)), scale0, int64(math.Nextafter(-0x1p62, 0)), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotQ, gotOK := exactFrameTick(tc.word, tc.scale)
			refQ, refOK := func() (uint64, bool) {
				q, ref, ok := tickReference(tc.word, tc.scale)
				return q, ok && tc.word == ref
			}()
			if gotOK != tc.want || gotOK != refOK {
				t.Fatalf("ok mismatch: got=%v want=%v ref=%v", gotOK, tc.want, refOK)
			}
			if gotOK && (int64(gotQ) != tc.wantQ || gotQ != refQ) {
				t.Fatalf("q mismatch: got=%d want=%d ref=%d", int64(gotQ), tc.wantQ, int64(refQ))
			}
		})
	}
}

func TestFrameTicksMergeRoundTripAllLayouts(t *testing.T) {
	const places uint8 = 2
	scale := math.Pow10(int(places))
	opts := Options{Strategy: FrameTicks, Decimal: true, Places: places}

	toWords := func(qs []int64) []uint64 {
		w := make([]uint64, len(qs))
		for i, q := range qs {
			w[i] = math.Float64bits(float64(q) / scale)
		}
		return w
	}

	makeSeries := func(n int, fn func(i int) int64) []uint64 {
		qs := make([]int64, n)
		for i := range n {
			qs[i] = fn(i)
		}
		return toWords(qs)
	}

	cases := []struct {
		name  string
		words []uint64
	}{
		{"single_const", toWords([]int64{42})},
		{"short_const_narrow", makeSeries(8, func(int) int64 { return 123 })},
		{"large_const_wide", makeSeries(64, func(int) int64 { return 5_000_000 })},
		{"stride_pos", makeSeries(128, func(i int) int64 { return 100 + int64(i)*3 })},
		{"stride_neg_wide", makeSeries(128, func(i int) int64 { return 100_000 - int64(i)*7 })},
		{"up_bits", makeSeries(128, func(i int) int64 { return 50 + int64(i/3) + int64(i%7/6) })},
		{"down_bits", makeSeries(128, func(i int) int64 { return 500 - int64(i/4) - int64(i%5/4) })},
		{"periodic_up", makeSeries(128, func(i int) int64 { return 20 + int64((i+2)/5) })},
		{"periodic_down", makeSeries(128, func(i int) int64 { return 200 - int64((i+3)/6) })},
		{"delta8", makeSeries(128, func(i int) int64 { return 1000 + int64((i*37)%11-5) })},
		{"offset8", makeSeries(128, func(i int) int64 { return int64((i * 53) % 200) })},
		{"offset16", makeSeries(128, func(i int) int64 { return 40_000 + int64((i*1973)%4000) })},
		{"sparse_changes_long", makeSeries(1024, func(i int) int64 {
			if i == 300 || i == 700 {
				return 999_999
			}
			return 500
		})},
		{"wide_prediction", makeSeries(128, func(i int) int64 {
			return int64(i*i*17 - i*3000 + (i%5)*500_000)
		})},
	}

	var enc Encoder
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := enc.Append(nil, Column{Kind: Float64, Words: tc.words}, opts)
			if err != nil {
				t.Fatal(err)
			}
			ticks := make([]uint64, len(tc.words))
			ok, err := DecodeDenseFrameTicks(encoded, places, ticks)
			if err != nil {
				t.Fatalf("DecodeDenseFrameTicks err: %v", err)
			}
			if !ok {
				// 某些宽序列可能被编码器选中 tickChanges / raw / prediction 等非 frameTicks 布局，回退必须正常。
				t.Skip("encoded with non-frameTicks layout; fallback path verified below")
			}
			reencoded, err := enc.AppendFrameTickValues(nil, ticks, places, opts)
			if err != nil {
				t.Fatalf("AppendFrameTickValues err: %v", err)
			}
			got := make([]uint64, len(tc.words))
			if err := DecodeDenseWords(reencoded, Float64, got); err != nil {
				t.Fatalf("DecodeDenseWords err: %v", err)
			}
			for i := range got {
				if got[i] != tc.words[i] {
					t.Fatalf("bit mismatch at row %d: got=%016x want=%016x", i, got[i], tc.words[i])
				}
			}
			// 仅当实际编成 frameTicks 布局时验证精度不匹配会安全回退（constant 瓦片按精确值重转，places+1 仍可精确表示）。
			if tc.name != "single_const" && tc.name != "large_const_wide" {
				ok2, err2 := DecodeDenseFrameTicks(encoded, places+1, ticks)
				if err2 != nil || ok2 {
					t.Fatalf("expected fallback on places mismatch, got ok=%v err=%v", ok2, err2)
				}
			}
		})
	}

	// 验证非十进制 / NaN / -0.0 均安全回退（ok=false, err=nil）。
	for _, fallback := range []struct {
		name  string
		words []uint64
	}{
		{"nan_const", []uint64{math.Float64bits(math.NaN()), math.Float64bits(math.NaN())}},
		{"neg_zero_const", []uint64{1 << 63, 1 << 63}},
		{"raw_floats", []uint64{math.Float64bits(1.23456789), math.Float64bits(9.87654321), math.Float64bits(3.14159265), math.Float64bits(2.71828182)}},
	} {
		t.Run("fallback_"+fallback.name, func(t *testing.T) {
			encoded, err := enc.Append(nil, Column{Kind: Float64, Words: fallback.words}, opts)
			if err != nil {
				t.Fatal(err)
			}
			dst := make([]uint64, len(fallback.words))
			ok, err := DecodeDenseFrameTicks(encoded, places, dst)
			if err != nil || ok {
				t.Fatalf("expected (false, nil), got (%v, %v)", ok, err)
			}
		})
	}

	// 验证损坏载荷返回 ErrFormat。
	t.Run("corrupt_rejected", func(t *testing.T) {
		good, err := enc.Append(nil, Column{Kind: Float64, Words: makeSeries(32, func(i int) int64 { return int64(i) })}, opts)
		if err != nil {
			t.Fatal(err)
		}
		bad := bytes.Clone(good[:len(good)-1])
		dst := make([]uint64, 32)
		if _, err := DecodeDenseFrameTicks(bad, places, dst); !errors.Is(err, ErrFormat) {
			t.Fatalf("expected ErrFormat for truncated payload, got %v", err)
		}
		if err := ValidateDenseHeader(bad[:3], Float64, 32); !errors.Is(err, ErrFormat) {
			t.Fatalf("expected ErrFormat for short header, got %v", err)
		}
		if err := ValidateDenseHeader(good, Int64, 32); !errors.Is(err, ErrFormat) {
			t.Fatalf("expected ErrFormat for kind mismatch, got %v", err)
		}
	})
}
