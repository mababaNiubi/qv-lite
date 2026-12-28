package qvp

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// v9 短行组。连续 SID、每条同宽，行号直接由 SID 算出。
// 00 00 (普通组禁止零行) | S | kind | width | timeMode | rows u16 | firstSID u32
// 时间、值分别按字节转置。共同时间轴只写一次。外层仍由帧保护 CRC。
const shortHeader = 12

type shortBatch struct {
	times  []int64
	words  []uint64
	width  int
	shared bool
}

func IsShort(raw []byte) bool { return len(raw) >= 2 && raw[0] == 0 && raw[1] == 0 }
func (g *Group) Short() bool  { return len(g.batch.times) != 0 }

// ShortMatches 检查常数时间寻址所依赖的 SID 和行数与外层目录一致。
func ShortMatches(data []byte, lo, hi uint32, rows int32) bool {
	if len(data) < shortHeader || hi < lo || rows <= 0 {
		return false
	}
	width := data[4]
	return (width == 1 || width == 2) && binary.LittleEndian.Uint32(data[8:]) == lo &&
		int32(binary.LittleEndian.Uint16(data[6:])) == rows && (uint64(hi)-uint64(lo)+1)*uint64(width) == uint64(rows)
}

// AddStoredWords 只暂存一组连续单点或双点。出现缺口、异宽或长列时
// 一次回退，之后沿用普通列，避免短长交错时产生大量独立小组。
func (g *Group) AddStoredWords(sid uint32, ts []int64, words []uint64) error {
	b := &g.batch
	kind := g.valueEncoder.kind
	if len(ts) > 2 || (kind != columncodec.Float64 && kind != columncodec.Int64 && kind != columncodec.Bool) ||
		(g.runs > 0 && (!g.Short() || b.width != len(ts) || uint64(sid) != uint64(g.lastSid)+1)) {
		return g.AddWords(sid, ts, words)
	}
	if !g.validRun(sid, ts, len(words)) || g.rows+len(ts) > MergeGroupRows {
		return columncodec.ErrColumn
	}
	if kind == columncodec.Bool {
		for _, v := range words {
			if v > 1 {
				return columncodec.ErrColumn
			}
		}
	}
	if g.runs == 0 {
		if err := g.valueEncoder.options.Validate(); err != nil {
			return err
		}
		b.width = len(ts)
		b.shared = true
	} else if b.shared && !slices.Equal(b.times[:b.width], ts) {
		b.shared = false
	}
	b.times = append(b.times, ts...)
	b.words = append(b.words, words...)
	g.noteBounds(sid, ts)
	g.lastSid, g.lastEnd = sid, ts[len(ts)-1]
	g.rows += len(ts)
	g.runs++
	return nil
}

func (g *Group) expandShort() error {
	if !g.Short() {
		return nil
	}
	b, first := g.batch, g.sidLo
	g.reset()
	for i := 0; i < len(b.times); i += b.width {
		if err := g.AddWords(first+uint32(i/b.width), b.times[i:i+b.width], b.words[i:i+b.width]); err != nil {
			return err
		}
	}
	return nil
}

func appendPlanes[T ~uint64 | ~int64](dst []byte, src []T, width int) []byte {
	n := len(src)
	dst = slices.Grow(dst, n*width)
	for j := 0; j < width; j++ {
		for _, v := range src {
			dst = append(dst, byte(uint64(v)>>(8*j)))
		}
	}
	return dst
}

// translatedStep 检查所有测线的时间向量是否依次平移相同距离。
// 只在整组严格成立且省空间时使用，时间无规律则保留逐行原位。
func translatedStep(ts []int64, w int) uint64 {
	if len(ts) <= w+1 || ts[w] <= ts[0] {
		return 0
	}
	step := uint64(ts[w]) - uint64(ts[0])
	for i := w; i < len(ts); i++ {
		if ts[i] <= ts[i-w] || uint64(ts[i])-uint64(ts[i-w]) != step {
			return 0
		}
	}
	return step
}

// 比较相同样本中可重复的四字节片段。固定工作区只用于选择值区顺序，
// 冲突只影响压缩机会，不影响精度。两种顺序等长且都支持按行定位。
func preferWholeWords(words []uint64) bool {
	n := min(len(words), 128) &^ 3
	if n == 0 {
		return false
	}
	var table [256]uint64
	hit := func(x uint32) int {
		k := (x * 0x9e3779b1) >> 24
		key := uint64(x) + 1
		if table[k] == key {
			return 1
		}
		table[k] = key
		return 0
	}
	score := 0
	for _, v := range words[:n] {
		score += hit(uint32(v)) + hit(uint32(v>>32))
	}
	if score == 0 {
		return false
	}
	clear(table[:])
	for shift := 0; shift < 64; shift += 8 {
		for i := 0; i < n; i += 4 {
			v := uint32(byte(words[i]>>shift)) | uint32(byte(words[i+1]>>shift))<<8 | uint32(byte(words[i+2]>>shift))<<16 | uint32(byte(words[i+3]>>shift))<<24
			score -= hit(v)
			if score <= 0 {
				return false
			}
		}
	}
	return true
}

const wholeWords byte = 0x80

func (g *Group) appendShort(dst []byte) []byte {
	b := &g.batch
	times := b.times
	var mode byte
	var step uint64
	if b.shared {
		times = times[:b.width]
		mode = 1
	} else if step = translatedStep(times, b.width); step != 0 {
		times = times[:b.width]
		mode = 2
	}
	kind := g.valueEncoder.kind
	if kind != columncodec.Bool && preferWholeWords(b.words) {
		mode |= wholeWords
	}
	dst = append(dst, 0, 0, 'S', byte(kind), byte(b.width), mode)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(g.rows))
	dst = binary.LittleEndian.AppendUint32(dst, g.sidLo)
	if step != 0 {
		dst = binary.LittleEndian.AppendUint64(dst, step)
	}
	dst = appendPlanes(dst, times, 8)
	if kind == columncodec.Bool {
		return appendPlanes(dst, b.words, 1)
	}
	if mode&wholeWords != 0 {
		dst = slices.Grow(dst, 8*len(b.words))
		for _, v := range b.words {
			dst = binary.LittleEndian.AppendUint64(dst, v)
		}
		return dst
	}
	return appendPlanes(dst, b.words, 8)
}

func planeWord(p []byte, n, i int) uint64 {
	_ = p[i+7*n]
	return uint64(p[i]) | uint64(p[i+n])<<8 | uint64(p[i+2*n])<<16 | uint64(p[i+3*n])<<24 | uint64(p[i+4*n])<<32 | uint64(p[i+5*n])<<40 | uint64(p[i+6*n])<<48 | uint64(p[i+7*n])<<56
}

func (s *Scratch) decodeShort(raw []byte, filter bool, sid uint32, kind columncodec.Kind, visit ColumnVisitor, start, end int64, lastOnly bool) error {
	if len(raw) < shortHeader || raw[2] != 'S' || raw[3] != byte(kind) || raw[5]&^wholeWords > 2 || kind == columncodec.Bool && raw[5]&wholeWords != 0 {
		return disk.ErrCorrupt
	}
	width := int(raw[4])
	n := int(binary.LittleEndian.Uint16(raw[6:]))
	first := binary.LittleEndian.Uint32(raw[8:])
	if width < 1 || width > 2 || n == 0 || n > MergeGroupRows || n%width != 0 || uint64(first)+uint64(n/width-1) > math.MaxUint32 {
		return disk.ErrCorrupt
	}
	nt := n
	if raw[5]&^wholeWords != 0 {
		nt = width
	}
	size := 8
	switch kind {
	case columncodec.Bool:
		size = 1
	case columncodec.Float64, columncodec.Int64:
	default:
		return disk.ErrCorrupt
	}
	offset := shortHeader
	var step uint64
	if raw[5]&^wholeWords == 2 {
		if n <= width+1 || len(raw) < offset+8 {
			return disk.ErrCorrupt
		}
		step = binary.LittleEndian.Uint64(raw[offset:])
		if step == 0 {
			return disk.ErrCorrupt
		}
		offset += 8
	}
	if len(raw) != offset+8*nt+n*size {
		return disk.ErrCorrupt
	}
	times, vals := raw[offset:offset+8*nt], raw[offset+8*nt:]
	if step != 0 {
		for j := 0; j < width; j++ {
			if step > (uint64(math.MaxInt64)-planeWord(times, nt, j))/uint64(n/width-1) {
				return disk.ErrCorrupt
			}
		}
	}
	lo, hi := 0, n
	if filter {
		if sid < first || sid-first >= uint32(n/width) {
			return nil
		}
		lo = int(sid-first) * width
		hi = lo + width
	}
	s.TS = slices.Grow(s.TS[:0], width)[:width]
	words := s.ensureWords(width)
	for i := lo; i < hi; i += width {
		shift := uint64(i/width) * step
		a, z := 0, 0
		for j := 0; j < width; j++ {
			k := i + j
			if nt != n {
				k = j
			}
			t := int64(planeWord(times, nt, k) + shift)
			if j > 0 && t <= s.TS[j-1] {
				return disk.ErrCorrupt
			}
			s.TS[j] = t
			if size == 1 {
				if vals[i+j] > 1 {
					return disk.ErrCorrupt
				}
				words[j] = uint64(vals[i+j])
			} else if raw[5]&wholeWords != 0 {
				words[j] = binary.LittleEndian.Uint64(vals[8*(i+j):])
			} else {
				words[j] = planeWord(vals, n, i+j)
			}
			if t < start {
				a++
			}
			if t <= end {
				z++
			}
		}
		if a < z {
			if lastOnly {
				a = z - 1
			}
			visit(first+uint32(i/width), s.TS[a:z], columncodec.Column{Kind: kind, Words: words[a:z]})
		}
	}
	return nil
}
