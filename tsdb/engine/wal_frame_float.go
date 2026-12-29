package engine

import (
	"encoding/binary"
	"math"
)

// 本文件实现浮点列式 WAL 子帧的编码与解码（边追加行边按列写缓冲，被 table_write.go 和 table_wal.go 调用）。
//
// 浮点子帧字节布局（所有整数小端）：
//
//	base varint | rows uvarint | flags u8 | [scale u8]
//	| series deltas varint × rows
//	| [time deltas varint × rows]          仅当未置位 colTimeSame（所有行时间戳都等于 base 时整列省略）
//	| [raw 位图 ceil(rows/64)×8B]          仅当定标值区与 raw 区同时存在时出现
//	| [定标整数值 varint × scaled 行数]      仅当置位 colScaled
//	| [原始 IEEE 754 值 8B × raw 行数]      仅当置位 colRaw
//
// 关键设计：
//   - 为什么按列写而不是“先攒行再按列遍历”？实测单趟边追加边写列缓冲更快；各列用 col{b, n} 保留满长度，
//     手写 zigzag varint 直接按索引写入，省去 encoding/binary 的切片头往返开销。
//   - NaN、Inf、负零或乘 10^scale 后超出 2^53 的异常值单独落入 raw 区，避免单个异常点拖累整批体积。
//   - maxScale=7：scale 字段上限为 7；精度 8–19 会在 table_write.go 先舍入再强制走 raw 区原样保存 8B 浮点位。

const (
	colTimeSame = 1 // 整帧所有行共享 base 时间戳
	colScaled   = 2 // 含十进制缩放整数值区
	colRaw      = 4 // 含原始 8B IEEE 754 浮点值区
	colFlags    = colTimeSame | colScaled | colRaw

	// maxScaled 为可由 float64 无损表示的整数上界（2^53）。
	maxScaled = 1 << 53
	// maxScale 是 WAL 子帧 scale 字段支持的最大小数位数。
	maxScale = 7
)

var pow10 = [8]float64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7}

// roundValue 按表精度（mul = 10^scale，0 表示不舍入）对 v 做十进制舍入。
// 返回舍入后的 float64、对应的定标整数 n 以及能否走定标区（scaled）。
// NaN、Inf、负零或超出 2^53 的值均返回 scaled=false 并原样落入 raw 区，防止缩放溢出或改写 NaN 载荷位。
func roundValue(v, mul float64) (rounded float64, n int64, scaled bool) {
	if mul == 0 {
		return v, 0, false
	}
	r := math.Round(v * mul)
	if r >= -maxScaled && r < maxScaled {
		rounded = r / mul
		if rounded == 0 && math.Signbit(rounded) {
			return rounded, 0, false
		}
		return rounded, int64(r), true
	}
	return v, 0, false
}

// -----------------------------------------------------------------------------
// 编码器：表写线程独占复用同一份 frameBuilder
// -----------------------------------------------------------------------------

// frameBuilder 在多个子帧之间复用各列底层切片，避免频繁分配。
type frameBuilder struct {
	sid, time, vals, raw col
	mask                 []uint64
	base                 int64
	rows                 int
	prev                 uint32
}

// col 保存单列字节缓冲：b 只扩不缩，n 记录当前已写字节数。
type col struct {
	b []byte
	n int
}

func (c *col) room(k int) {
	if c.n+k > len(c.b) {
		c.b = append(c.b, make([]byte, max(k, len(c.b)))...)
	}
}

func (c *col) varint(v int64) {
	u := uint64(v)<<1 ^ uint64(v>>63) // zigzag 编码，使正负小差值都只占少字节
	c.room(binary.MaxVarintLen64)
	b, i := c.b, c.n
	for u >= 0x80 {
		b[i] = byte(u) | 0x80
		u >>= 7
		i++
	}
	b[i] = byte(u)
	c.n = i + 1
}

func (c *col) uint64(v uint64) {
	c.room(8)
	binary.LittleEndian.PutUint64(c.b[c.n:], v)
	c.n += 8
}

func (f *frameBuilder) reset(base int64, rows int) {
	f.sid.n, f.time.n, f.vals.n, f.raw.n = 0, 0, 0, 0
	words := (rows + 63) >> 6
	if cap(f.mask) < words {
		f.mask = make([]uint64, words)
	}
	f.mask = f.mask[:words]
	clear(f.mask)
	f.base, f.rows, f.prev = base, 0, 0
}

// add 追加一行；scaled=true 时写入定标整数 n，否则置位 raw 位图并写入 v 的原始 IEEE 754 位。
func (f *frameBuilder) add(sid uint32, ts int64, scaled bool, n int64, v float64) {
	f.addCoordinates(sid, ts)
	if scaled {
		f.vals.varint(n)
	} else {
		f.mask[f.rows>>6] |= 1 << (f.rows & 63)
		f.raw.uint64(math.Float64bits(v))
	}
	f.rows++
}

func (f *frameBuilder) addCoordinates(sid uint32, ts int64) {
	f.sid.varint(int64(sid) - int64(f.prev))
	f.prev = sid
	d := ts - f.base
	if f.time.n != 0 || d != 0 {
		// 全部时间戳相同时省略整列；一旦出现首个非零差值，先给前面 f.rows 行各补 1 字节的 0 差值。
		if f.time.n == 0 {
			f.time.room(f.rows)
			clear(f.time.b[:f.rows])
			f.time.n = f.rows
		}
		f.time.varint(d)
	}
}

func (f *frameBuilder) appendColumns(dst []byte, scale int) []byte {
	hasScaled, hasRaw := f.vals.n != 0, f.raw.n != 0
	var flags byte
	if f.time.n == 0 {
		flags |= colTimeSame
	}
	if hasScaled {
		flags |= colScaled
	}
	if hasRaw {
		flags |= colRaw
	}
	dst = binary.AppendVarint(dst, f.base)
	dst = binary.AppendUvarint(dst, uint64(f.rows))
	dst = append(dst, flags)
	if hasScaled {
		dst = append(dst, byte(scale))
	}
	dst = append(dst, f.sid.b[:f.sid.n]...)
	dst = append(dst, f.time.b[:f.time.n]...)
	if hasScaled && hasRaw {
		for _, w := range f.mask {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
	}
	dst = append(dst, f.vals.b[:f.vals.n]...)
	dst = append(dst, f.raw.b[:f.raw.n]...)
	return dst
}

// -----------------------------------------------------------------------------
// 解码器：按原始写入顺序还原各行，保证同时间戳的“后到者赢”语义
// -----------------------------------------------------------------------------

// decodeFrameColumns 解码一条浮点列式子帧并按写入顺序回调 replay。
// 任何截断、标志位越界、剩余脏字节都会返回 errCorrupt。
func decodeFrameColumns(b []byte, replay func(sid uint32, ts int64, val float64), s *scratchRows) error {
	base, n := binary.Varint(b)
	if n <= 0 {
		return errCorrupt
	}
	b = b[n:]
	rows, n := binary.Uvarint(b)
	// 每行至少占 1 字节的 sid delta，超过剩余长度说明帧已损坏。
	if n <= 0 || rows == 0 || rows > uint64(len(b)) {
		return errCorrupt
	}
	b = b[n:]
	if len(b) == 0 {
		return errCorrupt
	}
	flags := b[0]
	b = b[1:]
	if flags&^colFlags != 0 || flags&colRaw == 0 && flags&colScaled == 0 {
		return errCorrupt
	}
	p := 1.0
	if flags&colScaled != 0 {
		if len(b) == 0 || b[0] > maxScale {
			return errCorrupt
		}
		p = pow10[b[0]]
		b = b[1:]
	}
	sids := s.sid[:0]
	var prev uint32
	for i := uint64(0); i < rows; i++ {
		d, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		b = b[n:]
		prev = uint32(int64(prev) + d)
		sids = append(sids, prev)
	}
	times := s.TS[:0]
	if flags&colTimeSame != 0 {
		for i := uint64(0); i < rows; i++ {
			times = append(times, base)
		}
	} else {
		for i := uint64(0); i < rows; i++ {
			d, n := binary.Varint(b)
			if n <= 0 {
				return errCorrupt
			}
			b = b[n:]
			times = append(times, base+d)
		}
	}
	// 只有定标区与 raw 区并存时才带位图；单区存在时所有行都归属该区。
	var mask []byte
	isRaw := func(i uint64) bool {
		if flags&colScaled == 0 {
			return true
		}
		return flags&colRaw != 0 && mask[i>>3]&(1<<(i&7)) != 0
	}
	if flags&colScaled != 0 && flags&colRaw != 0 {
		words := (rows + 63) >> 6
		if uint64(len(b)) < words*8 {
			return errCorrupt
		}
		mask, b = b[:words*8], b[words*8:]
	}
	vals := s.val[:0]
	for uint64(len(vals)) < rows {
		vals = append(vals, 0)
	}
	for i := uint64(0); i < rows; i++ {
		if isRaw(i) {
			continue
		}
		v, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		b = b[n:]
		vals[i] = float64(v) / p
	}
	for i := uint64(0); i < rows; i++ {
		if !isRaw(i) {
			continue
		}
		if len(b) < 8 {
			return errCorrupt
		}
		vals[i] = math.Float64frombits(binary.LittleEndian.Uint64(b))
		b = b[8:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	s.sid, s.TS, s.val = sids, times, vals
	for i := range vals {
		replay(sids[i], times[i], vals[i])
	}
	return nil
}
