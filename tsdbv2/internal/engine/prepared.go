package engine

import (
	"errors"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

var (
	// ErrInvalidSeriesRef rejects a zero handle, a handle from another table,
	// and a handle used after its table was reopened.
	ErrInvalidSeriesRef = errors.New("tsdbv2: invalid or foreign series reference")
	// ErrPreparedNotFloat rejects the prepared path on scalar, bool, text and
	// compound tables; those tables take ValuePoint batches instead.
	ErrPreparedNotFloat = errors.New("tsdbv2: prepared series writes require a float table")
)

// SeriesRef is a resolved tag. It is stable for the life of the DB that
// returned it, including across memtable seals and flushes. It must not be
// used after Close or after the directory is opened again. The zero value is
// invalid.
type SeriesRef struct {
	db *DB
	s  *series
}

// RefPoint is one point written through a SeriesRef.
type RefPoint struct {
	Ref       SeriesRef
	Timestamp int64
	Value     float64
}

// PrepareTags resolves or creates every tag once and returns handles for
// WriteBatchRefs. It validates the whole slice before creating any series.
//
// A producer that polls the same tags repeatedly can call PrepareTags once
// and then write with WriteBatchRefs, which skips the per-point tag hash and
// catalog lookup. For a one-shot tag set the preparation cost can outweigh
// that saving, so the ordinary WriteBatch remains the default.
func (db *DB) PrepareTags(tags []string) ([]SeriesRef, error) {
	// Close holds closeMu while it drains workers and closes the catalog.
	// Taking it here keeps a preparation from creating series after its
	// files are gone.
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	if err := db.err(); err != nil {
		return nil, err
	}
	if db.shared != nil && db.shared.kind != columncodec.Float64 {
		return nil, ErrPreparedNotFloat
	}
	for _, tag := range tags {
		if uint64(len(tag)) > maxSeriesName {
			return nil, ErrTagTooLong
		}
	}
	refs := make([]SeriesRef, len(tags))
	for i, tag := range tags {
		refs[i] = SeriesRef{db: db, s: db.resolveSeries(tag)}
	}
	return refs, nil
}

// PrepareTag resolves or creates one tag. It is the incremental form for a
// producer that discovers tags one at a time; use PrepareTags for a batch of
// new tags.
func (db *DB) PrepareTag(tag string) (SeriesRef, error) {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	if err := db.err(); err != nil {
		return SeriesRef{}, err
	}
	if db.shared != nil && db.shared.kind != columncodec.Float64 {
		return SeriesRef{}, ErrPreparedNotFloat
	}
	if uint64(len(tag)) > maxSeriesName {
		return SeriesRef{}, ErrTagTooLong
	}
	return SeriesRef{db: db, s: db.resolveSeries(tag)}, nil
}

// WriteBatchRefs 使用预解析的浮点序列句柄。句柄必须属于当前打开的表。
// 该入口与 WriteBatch 共用保留期、写入队列和发布流程。
func (db *DB) WriteBatchRefs(pts []RefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := db.err(); err != nil {
		return err
	}
	if db.shared != nil && db.shared.kind != columncodec.Float64 {
		return ErrPreparedNotFloat
	}
	for i := range pts {
		if pts[i].Ref.db != db || pts[i].Ref.s == nil {
			return ErrInvalidSeriesRef
		}
	}
	if err := db.waitWALBudget(); err != nil {
		return err
	}
	limit := db.writeCutoff()
	if limit > 0 {
		for i := range pts {
			if pts[i].Timestamp < limit {
				return ErrExpired
			}
		}
	}
	for i := range pts {
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
	}
	blk, err := db.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: pts[i].Ref.s, TS: pts[i].Timestamp, Word: math.Float64bits(pts[i].Value)})
	}
	db.acceptBatch(blk, len(pts))
	return nil
}

// WriteRef 用预解析句柄写一个点，是 WriteBatchRefs 的单点形式。
// 与 Write 一样，返回成功表示表已接收这个点；它不等待日志同步或刷出。
func (db *DB) WriteRef(ref SeriesRef, ts int64, value float64) error {
	if err := db.err(); err != nil {
		return err
	}
	if db.shared != nil && db.shared.kind != columncodec.Float64 {
		return ErrPreparedNotFloat
	}
	if ref.db != db || ref.s == nil {
		return ErrInvalidSeriesRef
	}
	if err := db.waitWALBudget(); err != nil {
		return err
	}
	if limit := db.writeCutoff(); limit > 0 && ts < limit {
		return ErrExpired
	}
	if ts < 0 {
		return ErrNegativeTime
	}
	blk, err := db.reserveBatch(1, 0)
	if err != nil {
		return err
	}
	blk.pts = append(blk.pts, ingestPoint{s: ref.s, TS: ts, Word: math.Float64bits(value)})
	db.acceptBatch(blk, 1)
	return nil
}
