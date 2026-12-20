package engine

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

// Keep the V1 numeric-string grammar and truncation toward zero. ParseFloat
// validates that grammar, but its rounded value cannot distinguish adjacent
// integers above 2^53. Accumulate the integer digits directly instead. A
// million-place exponent never allocates a million-place intermediate integer.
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
	// A decimal position is one digit. A hex position is four bits and the
	// exponent shifts by single bits (so a shift may split a hex digit).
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
			// Only hex input can have a fractional digit inside the last nibble.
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
	// A positive exponent can supply implicit zeros after the last digit.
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
