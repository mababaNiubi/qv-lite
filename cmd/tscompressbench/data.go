package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
)

type workload struct {
	name   string
	blocks []fixture
}

func synthetic(rows, blocks int, seed uint64, selected func(string) bool) []workload {
	type shape struct {
		name string
		kind columnType
		word func(int, int, *rand.Rand) uint64
		gap  func(*rand.Rand) uint64
		text func(int, *rand.Rand) string
		null func(int) bool
	}
	const epoch, second = 1_700_000_000_000_000_000, 1_000_000_000
	shapes := []shape{
		{name: "ts_periodic", kind: timestampColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			return epoch + uint64(i)*second
		}},
		{name: "ts_jitter", kind: timestampColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return epoch + uint64(i)*second + uint64(r.IntN(61)) - 30
		}},
		{name: "ts_gaps", kind: timestampColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return epoch + uint64(i+i/257*90)*second + uint64(r.IntN(17))
		}},
		{name: "ts_irregular", kind: timestampColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return epoch + uint64(i)*100_000_000 + uint64(r.IntN(100_000_000))
		}},
		{name: "int_ramp", kind: integerColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			return 1_000_000 + uint64(i)*5
		}},
		{name: "int_spikes", kind: integerColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			if r.IntN(250) == 0 {
				return r.Uint64()
			}
			return 10000 + uint64(i) + uint64(r.IntN(5))
		}},
		{name: "int_mixed", kind: integerColumn, word: func(i, n int, r *rand.Rand) uint64 {
			switch (i % n) * 4 / n {
			case 0:
				return 100
			case 1:
				return uint64(i/150 + 200)
			case 2:
				return uint64(i*2 + r.IntN(5))
			default:
				return uint64(5_000 + r.IntN(4096))
			}
		}},
		{name: "int_noise", kind: integerColumn, word: func(_, _ int, r *rand.Rand) uint64 { return r.Uint64() }},
		{name: "int_states", kind: integerColumn, word: func(_, _ int, r *rand.Rand) uint64 {
			return [...]uint64{100, 3000, 200000, 1 << 40, 1 << 51, 1 << 63}[r.IntN(6)]
		}},
		{name: "float_decimal", kind: floatColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return math.Float64bits(float64(i%2119+r.IntN(7)-1010) / 100)
		}},
		{name: "float_signal", kind: floatColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			return math.Float64bits(16 + math.Sin(float64(i)*0.003)*0.03)
		}},
		{name: "float_noise", kind: floatColumn, word: func(_, _ int, r *rand.Rand) uint64 {
			return math.Float64bits(15 + r.Float64()*3)
		}},
		{name: "float_nulls", kind: floatColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return math.Float64bits(float64(i+r.IntN(7)) / 1000)
		}, null: func(i int) bool { return i%257 < 11 }},
		{name: "bool_sparse", kind: boolColumn, word: func(_, _ int, r *rand.Rand) uint64 {
			if r.IntN(120) == 0 {
				return 1
			}
			return 0
		}},
		{name: "bool_noise", kind: boolColumn, word: func(_, _ int, r *rand.Rand) uint64 { return r.Uint64() & 1 }},
		{name: "str_states", kind: stringColumn, text: func(_ int, r *rand.Rand) string {
			return [...]string{"idle", "warming", "running", "warning", "maintenance", "offline"}[r.IntN(6)]
		}},
		{name: "str_prefix", kind: stringColumn, text: func(i int, r *rand.Rand) string {
			return fmt.Sprintf("plant/east/line-%02d/device-%06d/event/%08x", i/1500, i, r.Uint32())
		}},
		{name: "str_logs", kind: stringColumn, text: func(i int, r *rand.Rand) string {
			messages := [...]string{"request accepted", "socket timed out", "cache hit", "completed work unit", "queue temporarily full"}
			return fmt.Sprintf("%s host=%02d seq=%d trace=%016x", messages[r.IntN(len(messages))], r.IntN(50), i, r.Uint64())
		}},
		{name: "ts_quantized", kind: timestampColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return epoch + uint64(i)*second + uint64(r.IntN(61))*1_000_000
		}},
		{name: "ts_duplicates", kind: timestampColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			return epoch + uint64(i/4)*second
		}},
		{name: "ts_rate_switch", kind: timestampColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			cycle, position := i/613, i%613
			fast := min(position, 233)
			return epoch + uint64(cycle)*uint64(233*10_000_000+380*second) +
				uint64(fast)*10_000_000 + uint64(position-fast)*second
		}},
		{name: "ts_late", kind: timestampColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			t := epoch + uint64(i)*second
			if i%83 == 0 {
				t -= 3 * second
			}
			return t + uint64(r.IntN(41))
		}},
		{name: "ts_bursty", kind: timestampColumn, gap: func(r *rand.Rand) uint64 {
			x := r.IntN(100)
			if x < 2 {
				return 1<<33 + uint64(r.IntN(1000))
			}
			if x < 17 {
				return 1<<20 + uint64(r.IntN(10000))
			}
			return 20 + uint64(r.IntN(106))
		}},
		{name: "int_constant", kind: integerColumn, word: func(_, _ int, _ *rand.Rand) uint64 { return 728 }},
		{name: "int_counter_reset", kind: integerColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return uint64(i%4999*3 + r.IntN(3))
		}},
		{name: "int_wrap32", kind: integerColumn, word: func(i, n int, _ *rand.Rand) uint64 {
			return uint64(uint32((int64(i%n) - int64(n/2)) * 11))
		}},
		{name: "int_narrow_noise", kind: integerColumn, word: func(_, _ int, r *rand.Rand) uint64 {
			return uint64(int64(r.IntN(3001) - 1500))
		}},
		{name: "float_cross_zero", kind: floatColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return math.Float64bits(math.Sin(float64(i)*0.015)*0.003 + r.Float64()*0.000001)
		}},
		{name: "float_scale_switch", kind: floatColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			scale := [...]float64{1e-12, 0.1, 131072.1, 1e12}[(i/500)%4]
			return math.Float64bits(scale*(1+float64(i%500)*0.00001) + r.Float64()*scale/1e8)
		}},
		{name: "float_decimal_outlier", kind: floatColumn, word: func(i, n int, r *rand.Rand) uint64 {
			f := float64(i%1819+r.IntN(7)) / 100
			if i%n == n/2 {
				f = math.Nextafter(f, math.Inf(1))
			}
			return math.Float64bits(f)
		}},
		{name: "float_nonfinite", kind: floatColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			return [...]uint64{0, 1 << 63, 1, 0x7ff8000000000042, 0xfff8000000000084,
				0x7ff0000000000000, 0xfff0000000000000, math.Float64bits(131072.1)}[i%8]
		}},
		{name: "float_null_bursts", kind: floatColumn, word: func(i, _ int, r *rand.Rand) uint64 {
			return math.Float64bits(float64(i+r.IntN(7)) / 100)
		}, null: func(i int) bool { return i%4096 < 3200 }},
		{name: "int_all_null", kind: integerColumn, word: func(_, _ int, r *rand.Rand) uint64 {
			return r.Uint64()
		}, null: func(int) bool { return true }},
		{name: "bool_bursts", kind: boolColumn, word: func(i, _ int, _ *rand.Rand) uint64 {
			if i%1601 < 821 {
				return 1
			}
			return 0
		}},
		{name: "bool_constant", kind: boolColumn, word: func(_, _ int, _ *rand.Rand) uint64 { return 1 }},
		{name: "str_high_entropy", kind: stringColumn, text: func(_ int, r *rand.Rand) string {
			return fmt.Sprintf("%016x%016x", r.Uint64(), r.Uint64())
		}},
		{name: "str_unicode_nulls", kind: stringColumn, text: func(i int, r *rand.Rand) string {
			states := [...]string{"", "设备正常", "温度超限 🌡️", "機器停止", "再接続", "مستشعر", "↗️"}
			if i%8 == 0 {
				return fmt.Sprintf("站点/线路/小时/%d/设备-%08x", i/250, r.Uint32())
			}
			return states[r.IntN(len(states))]
		}, null: func(i int) bool { return i%33 < 5 }},
	}
	var out []workload
	for j, s := range shapes {
		if !selected(s.name) {
			continue
		}
		w := workload{name: s.name}
		for block := 0; block < blocks; block++ {
			rng := rand.New(rand.NewPCG(seed+uint64(j), uint64(block)))
			c := (column{kind: s.kind}).resize(rows)
			stamp := epoch + uint64(block)*(1<<49)
			if s.null != nil {
				c.valid = make([]byte, (rows+7)/8)
			}
			for i := 0; i < rows; i++ {
				row := block*rows + i
				if s.kind == stringColumn {
					c.text[i] = s.text(row, rng)
				} else if s.gap != nil {
					stamp += s.gap(rng)
					c.words[i] = stamp
				} else {
					c.words[i] = s.word(row, rows, rng)
				}
				if s.null != nil && !s.null(row) {
					c.valid[i/8] |= 1 << (i % 8)
				}
			}
			w.blocks = append(w.blocks, prepare(c))
		}
		out = append(out, w)
	}
	return append(out, applicationWorkloads(rows, blocks, seed, selected)...)
}

func readCSV(path, typeName string, rows int) (workload, error) {
	kind, ok := map[string]columnType{"ts": timestampColumn, "int": integerColumn,
		"float": floatColumn, "bool": boolColumn, "string": stringColumn}[typeName]
	if !ok {
		return workload{}, fmt.Errorf("unknown -type %q", typeName)
	}
	file, err := os.Open(path)
	if err != nil {
		return workload{}, err
	}
	defer file.Close()
	r := csv.NewReader(file)
	r.FieldsPerRecord = 1
	w := workload{name: "csv_" + typeName}
	c := column{kind: kind}
	row, textBytes := 0, 0
	for {
		record, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return workload{}, err
		}
		row++
		literal := record[0]
		i := c.rows()
		valid := literal != `\N`
		if !valid && c.valid == nil {
			c.valid = make([]byte, (rows+7)/8)
			for j := 0; j < i; j++ {
				c.valid[j/8] |= 1 << (j % 8)
			}
		}
		if valid && c.valid != nil {
			c.valid[i/8] |= 1 << (i % 8)
		}
		var word uint64
		if kind == stringColumn {
			if !valid {
				literal = ""
			}
			textBytes += len(literal)
			if textBytes > maxPayload-20*rows {
				return workload{}, fmt.Errorf("CSV block ending at record %d exceeds the text size limit", row)
			}
			c.text = append(c.text, literal)
		} else {
			if valid {
				word, err = parseWord(kind, strings.TrimSpace(literal))
				if err != nil {
					return workload{}, fmt.Errorf("CSV record %d: %w", row, err)
				}
			}
			c.words = append(c.words, word)
		}
		if c.rows() == rows {
			w.blocks = append(w.blocks, prepare(c))
			c, textBytes = column{kind: kind}, 0
		}
	}
	if n := c.rows(); n > 0 {
		if c.valid != nil {
			c.valid = c.valid[:(n+7)/8]
		}
		w.blocks = append(w.blocks, prepare(c))
	}
	if len(w.blocks) == 0 {
		return workload{}, fmt.Errorf("CSV contains no records")
	}
	return w, nil
}

func parseWord(kind columnType, s string) (uint64, error) {
	switch kind {
	case floatColumn:
		if bits, ok := strings.CutPrefix(s, "bits:"); ok {
			return strconv.ParseUint(bits, 16, 64)
		}
		v, err := strconv.ParseFloat(s, 64)
		return math.Float64bits(v), err
	case boolColumn:
		v, err := strconv.ParseBool(s)
		if v {
			return 1, err
		}
		return 0, err
	default:
		v, err := strconv.ParseInt(s, 10, 64)
		return uint64(v), err
	}
}
