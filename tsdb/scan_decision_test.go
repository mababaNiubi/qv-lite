package tsdb

import "testing"

// T-BF-05：段读取模式判定。旧实现是 "命中过半 || 命中 > 100" → 只要命中块数
// 超过 100 就把整个大段顺序读一遍（100 万块里命中 101 块也要读全段）。
func TestScanWholeSegmentDecision(t *testing.T) {
	cases := []struct {
		name     string
		matching int
		total    int
		want     bool
	}{
		{"tiny segment single block", 1, 1, false},
		{"tiny segment all", 3, 3, false},
		{"exactly 100 of large", 100, 100000, false},
		{"101 of large", 101, 100000, false}, // 旧实现会整段扫描
		{"101 of 200", 101, 200, true},
		{"just over half", 101, 199, true},
		{"half", 100, 200, false},
		{"all blocks", 500, 500, true},
		{"small segment all", 100, 100, false},
		{"huge matching", 100000, 100001, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := scanWholeSegment(tc.matching, tc.total); got != tc.want {
				t.Fatalf("scanWholeSegment(%d, %d) = %v, want %v", tc.matching, tc.total, got, tc.want)
			}
		})
	}
}
