package engine

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// 本文件是通用 Variant 表的写入分发入口（writeValueBatch），并实现定长标量表（Int64 / Bool）的 WAL 子帧编解码；
// 变长载荷表（String / Unknown / Structure）会在拿好 schemaGate 读锁后转交 table_write_payload.go。
//
// 子帧布局（小端；Int64/Bool/String/Unknown/Structure 共用同一帧头，由库级 WAL 统一做整块 CRC 校验）：
//
//	[len u32] [kind u8] [flags u8(colTimeSame)] [base varint] [rows uvarint]
//	[sid deltas varint × rows] [time deltas varint × rows (若未置位 colTimeSame)]
//	[值区：Int64 为 zigzag varint × rows；Bool 为紧凑位图 ceil(rows/8)B（尾字节高位必为 0）；变长表见 table_write_payload.go]
//
// 阅读顺序：入队分发 writeValueBatch → 编码 appendScalarBatch / appendScalarHeader / finishScalar → 解码 readScalarHeader / decodeScalarFrame。

// writeValueBatch 在申请队列空间和注册序列 ID 前完成整批校验与转换；
// 任一点不符合表类型定义即返回错误，调用方修正后可安全重交整批。
func (tbl *Table) writeValueBatch(pts []ValuePoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	if tbl.kind == qvp.Structure {
		// 结构表持 schemaGate 读锁，确保一整批都用同一个不可变模式版本编码（AddFields 拿写锁）。
		tbl.schemaGate.RLock()
		defer tbl.schemaGate.RUnlock()
	}
	if qvp.VariablePayload(tbl.kind) {
		return tbl.enqueuePayload(pts, limit)
	}
	words := make([]uint64, len(pts))
	for i, p := range pts {
		if limit > 0 && p.Timestamp < limit {
			return ErrExpired
		}
		if p.Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(p.Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
		v, err := valueWord(tbl.kind, p.Value)
		if err != nil {
			return fmt.Errorf("point %d: %w", i, err)
		}
		words[i] = v
	}
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i, p := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: tbl.resolveSeries(p.Tag), TS: p.Timestamp, Word: words[i]})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

// appendScalarBatch 由表写线程调用：把 Int64 或 Bool 子帧写入内存表未发布区，并追加编码到 walBuf。
func (tbl *Table) appendScalarBatch(m *tableBuffer, pts []ingestPoint) {
	kind := tbl.kind
	f := &tbl.write.frame
	f.reset(pts[0].TS, len(pts))
	for _, p := range pts {
		m.Append(&p.s.Series, row{TS: p.TS, Word: p.Word}, !tbl.noBufCache)
		f.addCoordinates(p.s.ID, p.TS)
		if kind == columncodec.Int64 {
			f.vals.varint(int64(p.Word))
		} else if p.Word != 0 {
			f.mask[f.rows>>6] |= 1 << (f.rows & 63)
		}
		f.rows++
	}
	m.Rows += len(pts)
	m.Bytes += int64(len(pts)) * 16
	tbl.write.walBuf = f.finishScalar(tbl.write.walBuf, kind)
}

func (f *frameBuilder) appendScalarHeader(dst []byte, kind columncodec.Kind) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, 0) // 子帧长度占位，写完值区后回填
	flags := byte(0)
	if f.time.n == 0 {
		flags = colTimeSame
	}
	dst = append(dst, byte(kind), flags)
	dst = binary.AppendVarint(dst, f.base)
	dst = binary.AppendUvarint(dst, uint64(f.rows))
	dst = append(dst, f.sid.b[:f.sid.n]...)
	return append(dst, f.time.b[:f.time.n]...)
}

func (f *frameBuilder) finishScalar(dst []byte, kind columncodec.Kind) []byte {
	start := len(dst)
	dst = f.appendScalarHeader(dst, kind)
	if kind == columncodec.Int64 {
		dst = append(dst, f.vals.b[:f.vals.n]...)
	} else {
		valueStart := len(dst)
		for _, w := range f.mask {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
		// 仅保留实际覆盖 rows 位所需的整字节数，多余填充位保持为 0。
		dst = dst[:valueStart+(f.rows+7)/8]
	}
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start-4))
	return dst
}

// readScalarHeader 校验并解出共用帧头（sid/TS 写入 s 复用缓冲），返回剩余的值区切片。
func (s *scratchRows) readScalarHeader(b []byte, kind columncodec.Kind) ([]byte, error) {
	if len(b) < 2 || b[0] != byte(kind) || b[1]&^colTimeSame != 0 {
		return nil, errCorrupt
	}
	same := b[1]&colTimeSame != 0
	base, n := binary.Varint(b[2:])
	if n <= 0 || base < 0 {
		return nil, errCorrupt
	}
	b = b[2+n:]
	rows, n := binary.Uvarint(b)
	// 每行至少占 1 字节的 sid delta，超过剩余长度说明帧头损坏。
	if n <= 0 || rows == 0 || rows > uint64(len(b)-n) {
		return nil, errCorrupt
	}
	b = b[n:]
	s.sid, s.TS = s.sid[:0], s.TS[:0]
	var prev int64
	for i := uint64(0); i < rows; i++ {
		d, n := binary.Varint(b)
		if n <= 0 || d < -prev || d > math.MaxUint32-prev {
			return nil, errCorrupt
		}
		prev += d
		s.sid = append(s.sid, uint32(prev))
		b = b[n:]
	}
	for i := uint64(0); i < rows; i++ {
		ts := base
		if !same {
			d, n := binary.Varint(b)
			if n <= 0 || d < -base || d > math.MaxInt64-base {
				return nil, errCorrupt
			}
			ts += d
			b = b[n:]
		}
		s.TS = append(s.TS, ts)
	}
	return b, nil
}

// decodeScalarFrame 解码 Int64 或 Bool 子帧并按写入顺序回调 restore。
func decodeScalarFrame(b []byte, kind columncodec.Kind, restore func(uint32, int64, uint64), s *scratchRows) error {
	b, err := s.readScalarHeader(b, kind)
	if err != nil {
		return err
	}
	rows := uint64(len(s.sid))
	if kind == columncodec.Bool {
		// 严格要求位图长度精确匹配，且最后字节超出 rows 的未使用高位必须全 0。
		if uint64(len(b)) != (rows+7)/8 || (rows%8 != 0 && b[len(b)-1]>>(rows%8) != 0) {
			return errCorrupt
		}
		for i, id := range s.sid {
			restore(id, s.TS[i], uint64(b[i/8]>>(i%8)&1))
		}
		return nil
	}
	for i, id := range s.sid {
		word, n := binary.Varint(b)
		if n <= 0 {
			return errCorrupt
		}
		restore(id, s.TS[i], uint64(word))
		b = b[n:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	return nil
}
