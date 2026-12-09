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

func (s *MergeScratch) DecodeColumns(raw []byte, kind columncodec.Kind, visit ColumnVisitor) error {
	if VariablePayload(kind) {
		return DecodeColumns(raw, false, 0, kind, visit, &s.rows)
	}
	kind = ScalarKind(kind)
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
		if cap(s.words) < run.Rows {
			// GroupReader 已保证单段行数不超过行组上限。
			s.words = make([]uint64, max(run.Rows, min(2*cap(s.words), MergeGroupRows)))
		}
		words := s.words[:run.Rows]
		if err := columncodec.DecodeDenseWords(run.Values, kind, words); err != nil {
			return fmt.Errorf("%w: value column: %w", disk.ErrCorrupt, err)
		}
		visit(run.SID, ts, columncodec.Column{Kind: kind, Words: words})
	}
	return nil
}
