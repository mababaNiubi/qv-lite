package engine

import (
	"context"

	"github.com/mababaNiubi/qv-lite/tsdb/columncodec"
)

// VisitRange visits one scalar series in ascending order from a single
// snapshot. Bounds are inclusive. Float and integer words preserve raw bits.
// The callback must return promptly and must not call back into the database.
func (d *Database) VisitRange(ctx context.Context, table, tag string, start, end int64, visit func(ts int64, bits uint64, text string) error) error {
	t, err := d.resolveExistingTable(table)
	if err != nil {
		return err
	}
	defer t.unpin()
	switch t.kind {
	case columncodec.Int64, columncodec.Float64, columncodec.Bool:
		return t.scanWords(tag, start, end, ctx, func(ts int64, v uint64) (bool, error) {
			err := visit(ts, v, "")
			return err == nil, err
		})
	case columncodec.String:
		return t.scanPayload(tag, start, end, ctx, func(ts int64, v string, _ *tableSchema) (bool, error) {
			err := visit(ts, 0, v)
			return err == nil, err
		})
	default:
		return ErrValueType
	}
}
