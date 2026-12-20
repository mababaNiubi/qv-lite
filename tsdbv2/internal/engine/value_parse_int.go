package engine

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

// parseIntegerText 把数字字符串按向零截断规则解析为 int64（兼容 V1 数值字符串语法）。
// 先用 ParseFloat 校验语法，但 >2^53 的相邻整数经 float64 舍入后会无法区分，因此改为直接逐位累加整数位；
// 超大指数也不会分配百万位的临时大整数。
func parseIntegerText(s string) (int64, error) {
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if errors.Is(err, strconv.ErrRange) {
		return 0, ErrIntegerRange
	}
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, ErrValueType
	}
	if math.Abs(f) < 1 {
		return 0, nil
	}
	if math.Abs(f) > 0x1p63 {
		return 0, ErrIntegerRange
	}
	s = strings.ReplaceAll(s, "_", "")
	neg := s[0] == '-'
	if neg || s[0] == '+' {
		s = s[1:]
	}
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	// 十进制每位占 1 个位置；十六进制每位占 4 bit，而 p/P 指数按单 bit 移动（可能劈开半字节）。
	expChars := "eE"
	width, base := int64(1), uint64(10)
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		s = s[2:]
		expChars = "pP"
		width, base = 4, 16
	}
	exp := int64(0)
	if i := strings.IndexAny(s, expChars); i >= 0 {
		exp, err = strconv.ParseInt(s[i+1:], 10, 64)
		if err != nil {
			return 0, ErrIntegerRange
		}
		s = s[:i]
	}
	before, _, _ := strings.Cut(s, ".")
	positions := int64(len(before))*width + exp
	var value uint64
	var fraction bool
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			continue
		}
		var digit uint64
		if c >= '0' && c <= '9' {
			digit = uint64(c - '0')
		} else {
			digit = uint64((c | 32) - 'a' + 10)
		}
		if positions <= 0 {
			fraction = fraction || digit != 0
			continue
		}
		mult := base
		if positions < width {
			// 只有十六进制输入的最后一个半字节可能同时含整数位与小数位。
			shift := width - positions
			fraction = fraction || digit&((1<<shift)-1) != 0
			digit >>= shift
			mult = 1 << positions
		}
		if value > (limit-digit)/mult {
			return 0, ErrIntegerRange
		}
		value = value*mult + digit
		positions -= width
	}
	// 正指数可能在最后一位数字后补出隐含的零。
	for positions > 0 {
		mult := base
		if positions < width {
			mult = 1 << positions
		}
		if value > limit/mult {
			return 0, ErrIntegerRange
		}
		value *= mult
		positions -= width
	}
	if value == limit && fraction {
		return 0, ErrIntegerRange
	}
	if neg {
		return -int64(value), nil
	}
	return int64(value), nil
}
