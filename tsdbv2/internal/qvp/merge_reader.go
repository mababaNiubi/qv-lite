package qvp

import (
	"fmt"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// MergeScratch 由单个归并游标持有，依次解出整个行组。时间戳和稠密数值
// 由回调借用，游标在下一段覆盖工作区之前复制当前段。
type MergeScratch struct {
	rows  Scratch
	words []uint64
}

// MergeColumnVisitor 接收归并游标解码结果：
//   - rawValues 非空时表示该 run 未解值列、可直接原样搬运（col.Words 为空）；
//   - isTicks 为 true 时 col.Words 中存放的是同精度 frameTicks 整数刻度。
type MergeColumnVisitor func(sid uint32, ts []int64, col columncodec.Column, rawValues []byte, isTicks bool)

func (s *MergeScratch) ensureWords(rows int) []uint64 {
	if cap(s.words) < rows {
		// GroupReader 已保证单段行数不超过行组上限。
		s.words = make([]uint64, max(rows, min(2*cap(s.words), MergeGroupRows)))
	}
	return s.words[:rows]
}

// DecodeRawWords 供直搬长段横跨过期线时懒解码复用工作区。
func (s *MergeScratch) DecodeRawWords(rawValues []byte, kind columncodec.Kind, rows int) ([]uint64, error) {
	words := s.ensureWords(rows)
	if err := columncodec.DecodeDenseWords(rawValues, kind, words); err != nil {
		return nil, fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
	}
	return words, nil
}

// DecodeMergeColumns 支持合并路径的值列直搬（rawMinRows > 0）与十进制整数刻度直通（useTicks）。
func (s *MergeScratch) DecodeMergeColumns(raw []byte, kind columncodec.Kind, rawMinRows int, useTicks bool, places uint8, visit MergeColumnVisitor) error {
	if VariablePayload(kind) {
		return DecodeColumns(raw, false, 0, kind, func(sid uint32, ts []int64, col columncodec.Column) {
			visit(sid, ts, col, nil, false)
		}, &s.rows)
	}
	g, err := OpenGroup(raw)
	if err != nil {
		return err
	}
	for g.More() {
		run, err := g.Next()
		if err != nil {
			return err
		}
		ts, rest, err := disk.DecodeTimeBlock(run.Times, g.Base(), run.Rows, s.rows.TS[:0])
		if err != nil || len(rest) != 0 {
			return disk.ErrCorrupt
		}
		s.rows.TS = ts
		if rawMinRows > 0 && run.Rows >= rawMinRows {
			if err := columncodec.ValidateDenseHeader(run.Values, kind, run.Rows); err != nil {
				return fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
			}
			visit(run.SID, ts, columncodec.Column{Kind: kind}, run.Values, false)
			continue
		}
		words := s.ensureWords(run.Rows)
		if useTicks && kind == columncodec.Float64 {
			ok, err := columncodec.DecodeDenseFrameTicks(run.Values, places, words)
			if err != nil {
				return fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
			}
			if ok {
				visit(run.SID, ts, columncodec.Column{Kind: kind, Words: words}, nil, true)
				continue
			}
		}
		if err := columncodec.DecodeDenseWords(run.Values, kind, words); err != nil {
			return fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
		}
		visit(run.SID, ts, columncodec.Column{Kind: kind, Words: words}, nil, false)
	}
	return nil
}

func (s *MergeScratch) DecodeColumns(raw []byte, kind columncodec.Kind, visit ColumnVisitor) error {
	return s.DecodeMergeColumns(raw, kind, 0, false, 0, func(sid uint32, ts []int64, col columncodec.Column, _ []byte, _ bool) {
		visit(sid, ts, col)
	})
}
