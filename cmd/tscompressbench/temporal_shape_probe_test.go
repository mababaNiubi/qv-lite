package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

const temporalRows = 512

type temporalMode byte

const (
	temporalLevel temporalMode = iota
	temporalDelta
	temporalSlope
	temporalGain
	temporalMid
	temporalEnds
)

// All numeric transforms use the same carrier. Low bytes stay together by position.
// A zero-byte body stores only the positions and values of the nonzero symbols.
func appendTemporalBand(dst []byte, u []uint64) []byte {
	w, count, _ := layeredWidth(u, true)
	dst = binary.AppendUvarint(append(dst, byte(w)), uint64(count))
	dst = appendBytePlanes(dst, u, w)
	if count == 0 {
		return dst
	}
	last := -1
	for i, v := range u {
		if v>>(8*w) != 0 {
			dst = binary.AppendUvarint(dst, uint64(i-last))
			last = i
		}
	}
	for _, v := range u {
		if high := v >> (8 * w); high != 0 {
			dst = binary.AppendUvarint(dst, high)
		}
	}
	return dst
}

func readTemporalBand(r *byteReader, u []uint64) {
	w, count := int(r.octet()), r.uvarint()
	if w > 8 || count > uint64(len(u)) || w == 8 && count != 0 {
		r.err = errBlock
		return
	}
	low := r.take(len(u) * w)
	if r.err != nil {
		return
	}
	clear(u)
	for p := range w {
		for i, b := range low[p*len(u) : (p+1)*len(u)] {
			u[i] |= uint64(b) << (8 * p)
		}
	}
	var pos [temporalRows]int
	last := -1
	for j := range int(count) {
		gap := r.uvarint()
		if gap == 0 || gap > uint64(len(u)-1-last) {
			r.err = errBlock
			return
		}
		last += int(gap)
		pos[j] = last
	}
	for _, i := range pos[:count] {
		v := r.uvarint()
		if v == 0 || bits.Len64(v) > 64-8*w {
			r.err = errBlock
			return
		}
		u[i] |= v << (8 * w)
	}
}

// Fit one constant per tile to successive increments, through the origin.
// Only the stored integer is used for decoding, independent of the writer's fit.
func temporalGainEighths(q []int64) int64 {
	var cross, energy float64
	for i := 2; i < len(q); i++ {
		last, now := float64(q[i-1]-q[i-2]), float64(q[i]-q[i-1])
		cross += last * now
		energy += last * last
	}
	if energy == 0 {
		return 0
	}
	return int64(math.Round(max(-8., min(8., 8*cross/energy))))
}

func temporalPrediction(mode temporalMode, q []int64, i int, base, gain int64) int64 {
	if mode == temporalLevel {
		return base
	}
	if mode == temporalSlope && i >= 2 {
		return 2*q[i-1] - q[i-2]
	}
	if mode == temporalGain && i >= 2 {
		return q[i-1] + gain*(q[i-1]-q[i-2])/8
	}
	return q[i-1]
}

// On a stepped trace an interior point often equals one of the two endpoints.
// On a rising or falling trace it may instead lie close to their midpoint.
// If both ends agree we still represent an arbitrary interior excursion.
func temporalOddSymbol(mode temporalMode, x, left, right int64) uint64 {
	mid := (left + right) >> 1
	if mode == temporalEnds && left != right {
		switch x {
		case left:
			return 0
		case right:
			return 1
		}
		return 2 + tsdb.ZigZagEncode(x-mid)
	}
	return tsdb.ZigZagEncode(x - mid)
}

func temporalOddValue(mode temporalMode, u uint64, left, right int64) int64 {
	if mode == temporalEnds && left != right {
		switch u {
		case 0:
			return left
		case 1:
			return right
		}
		u -= 2
	}
	return ((left + right) >> 1) + tsdb.ZigZagDecode(u)
}

func appendTemporalValues(dst []byte, mode temporalMode, q []int64, u []uint64) []byte {
	base := q[0]
	if mode == temporalLevel {
		var ordered [temporalRows]int64
		tmp := ordered[:len(q)]
		copy(tmp, q)
		slices.Sort(tmp)
		base = tmp[len(tmp)/2]
	}
	dst = binary.AppendUvarint(dst, tsdb.ZigZagEncode(base))
	if mode <= temporalGain {
		var gain int64
		if mode == temporalGain {
			gain = temporalGainEighths(q)
			dst = append(dst, byte(gain+8))
		}
		start := 1
		if mode == temporalLevel {
			start = 0
		}
		for i := start; i < len(q); i++ {
			u[i] = tsdb.ZigZagEncode(q[i] - temporalPrediction(mode, q, i, base, gain))
		}
		return appendTemporalBand(dst, u[start:])
	}
	anchors := (len(q) + 1) / 2
	for i := 1; i < anchors; i++ {
		u[i-1] = tsdb.ZigZagEncode(q[2*i] - q[2*i-2])
	}
	dst = appendTemporalBand(dst, u[:anchors-1])
	for j := range len(q) / 2 {
		i := 2 * j
		u[j] = temporalOddSymbol(mode, q[i+1], q[i], q[min(i+2, 2*(anchors-1))])
	}
	return appendTemporalBand(dst, u[:len(q)/2])
}

func readTemporalValues(r *byteReader, mode temporalMode, q []int64, u []uint64) {
	base := tsdb.ZigZagDecode(r.uvarint())
	q[0] = base
	if mode <= temporalGain {
		var gain int64
		if mode == temporalGain {
			gain = int64(r.octet()) - 8
			if gain > 8 {
				r.err = errBlock
				return
			}
		}
		start := 1
		if mode == temporalLevel {
			start = 0
		}
		readTemporalBand(r, u[start:])
		for i := start; i < len(q); i++ {
			q[i] = temporalPrediction(mode, q, i, base, gain) + tsdb.ZigZagDecode(u[i])
		}
		return
	}
	anchors := (len(q) + 1) / 2
	readTemporalBand(r, u[:anchors-1])
	for i := 1; i < anchors; i++ {
		q[2*i] = q[2*i-2] + tsdb.ZigZagDecode(u[i-1])
	}
	readTemporalBand(r, u[:len(q)/2])
	for j := range len(q) / 2 {
		i := 2 * j
		q[i+1] = temporalOddValue(mode, u[j], q[i], q[min(i+2, 2*(anchors-1))])
	}
}

func temporalTick(word uint64, kind columnType, places uint8) (int64, uint64, bool) {
	q, repair, ok := word, uint64(0), true
	if kind == floatColumn {
		q, repair, ok = nearestLayeredTick(word, decimalScales[places])
	}
	return int64(q), repair, ok && int64(q) > -(1<<50) && int64(q) < 1<<50
}

func temporalCodec(name string, kind columnType, places uint8, mode temporalMode) floatProbeCodec {
	var dst, repairs []byte
	var ticks [temporalRows]int64
	var symbols [temporalRows]uint64
	var decoded column
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		dst = append(dst[:0], byte(mode), byte(kind), places)
		for start := 0; start < len(f.words); start += temporalRows {
			part := f.words[start:min(len(f.words), start+temporalRows)]
			last, count := -1, 0
			repairs = repairs[:0]
			raw := false
			for i, w := range part {
				q, repair, ok := temporalTick(w, kind, places)
				if !ok {
					raw = true // Bounds the sums used by the midpoint and slope.
					break
				}
				ticks[i] = q
				if repair != 0 {
					repairs = binary.AppendUvarint(repairs, uint64(i-last))
					repairs = binary.AppendUvarint(repairs, repair)
					last, count = i, count+1
				}
			}
			if raw {
				dst = append(dst, 0)
				for _, w := range part {
					dst = binary.LittleEndian.AppendUint64(dst, w)
				}
				continue
			}
			dst = binary.AppendUvarint(append(dst, 1), uint64(count))
			dst = appendTemporalValues(dst, mode, ticks[:len(part)], symbols[:len(part)])
			dst = append(dst, repairs...)
		}
		return dst, nil
	}, decode: func(buf []byte, rows int) (column, error) {
		r := byteReader{b: buf}
		m, k, p := temporalMode(r.octet()), columnType(r.octet()), int(r.octet())
		if rows < 1 || rows > maxRows || m > temporalEnds || k != kind || p >= len(decimalScales) {
			return column{}, errBlock
		}
		decoded.kind = k
		decoded = decoded.resize(rows)
		for start := 0; start < rows; start += temporalRows {
			part := decoded.words[start:min(rows, start+temporalRows)]
			switch r.octet() {
			case 0:
				for i := range part {
					part[i] = r.word()
				}
			case 1:
				count := r.uvarint()
				if count > uint64(len(part)) || k != floatColumn && count != 0 {
					return column{}, errBlock
				}
				q := ticks[:len(part)]
				readTemporalValues(&r, m, q, symbols[:len(part)])
				if r.err != nil {
					return column{}, r.err
				}
				for i, v := range q {
					if v <= -(1<<50) || v >= 1<<50 {
						return column{}, errBlock
					}
					part[i] = uint64(v)
					if k == floatColumn {
						part[i] = math.Float64bits(float64(v) / decimalScales[p])
					}
				}
				last := -1
				for range count {
					gap, repair := r.uvarint(), r.uvarint()
					if gap == 0 || gap > uint64(len(part)-1-last) || repair == 0 {
						return column{}, errBlock
					}
					last += int(gap)
					part[last] ^= repair
				}
			default:
				return column{}, errBlock
			}
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

type temporalSource struct {
	Name        string
	Kind        string
	Places      uint8
	Categorical bool
	Period      int
}

func TestTemporalShapeBoundaries(t *testing.T) {
	for _, kind := range []columnType{integerColumn, floatColumn} {
		for _, mode := range []temporalMode{temporalLevel, temporalDelta, temporalSlope, temporalGain, temporalMid, temporalEnds} {
			codec := temporalCodec("boundary", kind, 3, mode)
			for _, n := range []int{1, 2, 3, 511, 512, 513, 1025} {
				f := fixture{column: column{kind: kind, words: make([]uint64, n)}}
				for i := range f.words {
					v := int64(-9)
					if i%6 == 1 {
						v = 300
					}
					if kind == integerColumn {
						f.words[i] = uint64(v)
					} else {
						f.words[i] = math.Float64bits(float64(v) / 1000)
					}
				}
				if kind == floatColumn {
					f.words[0] = math.Float64bits(math.Copysign(0, -1))
					if n > 512 {
						f.words[512] = 0x7ff8000000000042
					}
				} else if n > 512 {
					f.words[512] = uint64(1) << 63
				}
				b, err := codec.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				got, err := codec.decode(b, n)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = compare(f.column, got, false); err != nil {
					t.Fatalf("mode %d, n %d: %v", mode, n, err)
				}
				if _, err = codec.decode(b[:len(b)-1], n); err == nil {
					t.Fatal("incomplete payload was accepted")
				}
			}
		}
	}
}

func readTemporalWork(t testing.TB, directory string, src temporalSource, split string, kind columnType) workload {
	t.Helper()
	buf, err := os.ReadFile(filepath.Join(directory, src.Name+"."+split+".bin"))
	if err != nil {
		t.Fatal(err)
	}
	w := workload{name: src.Name}
	for len(buf) >= 4 {
		n := int(binary.LittleEndian.Uint32(buf))
		buf = buf[4:]
		if n < 1 || n > len(buf)/16 {
			t.Fatal("invalid segment")
		}
		for n > 0 {
			size := min(16384, n)
			c := column{kind: kind, words: make([]uint64, size)}
			stamps := make([]int64, size)
			for i := range size {
				stamps[i] = int64(binary.LittleEndian.Uint64(buf))
				c.words[i] = binary.LittleEndian.Uint64(buf[8:])
				buf = buf[16:]
			}
			f := prepare(c)
			f.times = stamps
			w.blocks = append(w.blocks, f)
			n -= size
		}
	}
	if len(buf) != 0 || len(w.blocks) == 0 {
		t.Fatal("incomplete series")
	}
	return w
}

type temporalSize struct {
	Payload    int64 `json:"payload"`
	File       int64 `json:"file"`
	FrameInput int   `json:"frame_input"`
	Zstd       int   `json:"zstd"`
	Sequences  int   `json:"sequences"`
	Literals   int   `json:"literals"`
}

type temporalResult struct {
	Name  string                  `json:"name"`
	Split string                  `json:"split"`
	Rows  int                     `json:"rows"`
	Bytes map[string]temporalSize `json:"bytes"`
	// A rounded production setting can change bits. Record its rejection.
	Rejected    map[string]string    `json:"rejected,omitempty"`
	GainEighths map[int64]int        `json:"gain_eighths,omitempty"`
	DeltaLayout *temporalDeltaLayout `json:"delta_layout,omitempty"`
}

type temporalDeltaLayout struct {
	Groups        int `json:"groups"`
	HighParts     int `json:"high_parts"`
	PositionBytes int `json:"position_bytes"`
	SeedBytes     int `json:"seed_bytes"`
}

func measureTemporalGroups(work workload, kind columnType, places uint8) (map[int64]int, *temporalDeltaLayout) {
	h := make(map[int64]int)
	var q [temporalRows]int64
	var u [temporalRows]uint64
	var buf [10]byte
	layout := new(temporalDeltaLayout)
	for _, f := range work.blocks {
		for i := 0; i < f.rows(); i += temporalRows {
			group := f.words[i:min(i+temporalRows, f.rows())]
			ok := true
			for j, w := range group {
				q[j], _, ok = temporalTick(w, kind, places)
				if !ok {
					break
				}
			}
			if ok {
				h[temporalGainEighths(q[:len(group)])]++
				layout.Groups++
				layout.SeedBytes += binary.PutUvarint(buf[:], tsdb.ZigZagEncode(q[0]))
				changes := u[:len(group)-1]
				for j := range changes {
					changes[j] = tsdb.ZigZagEncode(q[j+1] - q[j])
				}
				w, n, _ := layeredWidth(changes, true)
				layout.HighParts += n
				last := -1
				for j, v := range changes {
					if v>>(8*w) != 0 {
						layout.PositionBytes += binary.PutUvarint(buf[:], uint64(j-last))
						last = j
					}
				}
			}
		}
	}
	return h, layout
}

func TestTemporalShapeFiles(t *testing.T) {
	dir := os.Getenv("QV_TEMPORAL_INPUT")
	if dir == "" {
		t.Skip("export the dated public source windows with feature_review/temporal.py")
	}
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var sources []temporalSource
	if err = json.Unmarshal(b, &sources); err != nil || len(sources) == 0 {
		t.Fatalf("invalid manifest: %v", err)
	}
	var results []temporalResult
	frameCompressor := tsdb.ZstdCompressor{CompressLiterals: os.Getenv("QV_TEMPORAL_ZSTD_LITERALS") == "1"}
	for _, src := range sources {
		kind, ok := map[string]columnType{"float": floatColumn, "int": integerColumn, "bool": boolColumn}[src.Kind]
		if !ok || int(src.Places) >= len(decimalScales) {
			t.Fatal("invalid column schema")
		}
		for _, split := range []string{"fit", "check"} {
			t.Run(src.Name+"/"+split, func(t *testing.T) {
				work := readTemporalWork(t, dir, src, split, kind)
				rows := 0
				for _, f := range work.blocks {
					rows += f.rows()
				}
				current := layeredCurrent(kind, 16384, -1)
				opt := columncodec.Options{Decimal: kind == floatColumn, Places: src.Places}
				codecs := []floatProbeCodec{current, reviewColumnCodec("qvc", kind, opt)}
				if src.Categorical {
					codecs = append(codecs, newLayeredStates("ids", kind, false, current), newLayeredStates("runs", kind, true, current))
				} else {
					if kind == floatColumn {
						exact := layeredCurrent(kind, 16384, int(src.Places))
						exact.name = "current-decimal"
						previous := layeredTickOptions{mode: layeredD1, decimals: src.Places,
							tileRows: temporalRows, planes: true, correct: true, splitHigh: true}
						codecs = append(codecs, exact, fieldExactTicks(16384, src.Places),
							newLayeredTickCodec("prior-delta", previous))
						previous.mode = layeredD2
						codecs = append(codecs, newLayeredTickCodec("prior-slope", previous))
						for _, policy := range []struct {
							name     string
							strategy columncodec.Strategy
						}{
							{"dictionary", columncodec.FloatDictionary}, {"repairs", columncodec.TickRepairs}, {"spikes", columncodec.SparseSpikes},
						} {
							o := opt
							o.Strategy = policy.strategy
							codecs = append(codecs, reviewColumnCodec(policy.name, kind, o))
						}
					}
					if src.Period > 0 {
						o := opt
						o.Strategy, o.Period = columncodec.Periodic, src.Period
						codecs = append(codecs, reviewColumnCodec("period", kind, o))
					}
					for m, n := range []string{"level", "delta", "slope", "gain", "mid", "ends"} {
						codecs = append(codecs, temporalCodec(n, kind, src.Places, temporalMode(m)))
					}
				}
				result := temporalResult{Name: src.Name, Split: split, Rows: rows, Bytes: make(map[string]temporalSize), Rejected: make(map[string]string)}
				if !src.Categorical {
					result.GainEighths, result.DeltaLayout = measureTemporalGroups(work, kind, src.Places)
				}
				stamps, step, err := floatProbeTimes(work)
				if err != nil {
					t.Fatal(err)
				}
				tmp := t.TempDir()
				for _, c := range codecs {
					if c.name == "current-decimal" || c.name == "exact-ticks-simple8b" {
						if err := checkFieldValueRoundTrip(work, c); err != nil {
							result.Rejected[c.name] = err.Error()
							continue
						}
					}
					size := temporalSize{}
					path := filepath.Join(tmp, c.name+".tsb")
					captured := &zstdCapturedFrames{ZstdCompressor: frameCompressor}
					size.File = checkFramedProbe(t, c, work, stamps, step, path, captured)
					for i, frame := range captured.compressed {
						seq, lit, _, err := inspectZstdFrame(frame)
						if err != nil {
							t.Fatal(err)
						}
						size.FrameInput += len(captured.frames[i])
						size.Zstd += len(frame)
						size.Sequences += seq
						size.Literals += lit
					}
					for _, f := range work.blocks {
						p, err := c.encode(f)
						if err != nil {
							t.Fatal(err)
						}
						size.Payload += int64(len(p))
					}
					result.Bytes[c.name] = size
					if os.Getenv("QV_TEMPORAL_CPU") == "1" && split == "check" {
						// The shared timer assumes equal-length blocks. Use the first
						// actual block so tails and gaps cannot bias its row denominator.
						sample := workload{name: work.name, blocks: work.blocks[:1]}
						measureZstdCooperation(t, c, sample, stamps[:1], filepath.Join(tmp, c.name+"-cpu.tsb"))
						logFieldDecodeCost(t, sample, c)
					}
				}
				results = append(results, result)
			})
		}
	}
	if path := os.Getenv("QV_TEMPORAL_RESULT"); path != "" && !t.Failed() {
		lines := make([][]byte, 0, len(results))
		for _, result := range results {
			line, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			lines = append(lines, line)
		}
		out := append([]byte("[\n"), bytes.Join(lines, []byte(",\n"))...)
		if err := os.WriteFile(path, append(out, ']', '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
}
