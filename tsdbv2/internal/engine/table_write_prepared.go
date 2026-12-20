package engine

import (
	"errors"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// 本文件提供高频轮询同一批浮点 tag 时的预解析句柄快路径（PrepareTag(s) / WriteRef / WriteBatchRefs）。
//
// 关键设计：
//   - 返回的 SeriesRef 直接持有 *series 指针，写入时跳过 tag 哈希计算和 seriesCatalog 查找；
//     仅支持浮点表，关表或重开目录后失效（绝不能跨表/跨重启复用）。
//   - PrepareTag(s) 持 closeMu 防止与 close() 并发在目录关闭后创建新序列。
//   - 注意：若提前 Prepare 大量暂时不写的 tag，首个引用更高 ID 的写入块会在 table_wal.go 中
//     按连续 ID 顺序补声明中间所有未写过的 tag 名称，可能放大首个 WAL 块。

var (
	// ErrInvalidSeriesRef 拒绝零值句柄、跨表句柄以及关表/重开后的旧句柄。
	ErrInvalidSeriesRef = errors.New("tsdbv2: invalid or foreign series reference")
	// ErrPreparedNotFloat 拒绝在非浮点表上使用预解析写入入口（其他类型请使用 ValueTable）。
	ErrPreparedNotFloat = errors.New("tsdbv2: prepared series writes require a float table")
)

// SeriesRef 是当前打开的表内预解析的序列句柄（关表或重开后失效，零值无效）。
type SeriesRef struct {
	tbl *Table
	s   *series
}

// RefPoint 是通过 SeriesRef 提交的浮点采样点。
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
func (tbl *Table) PrepareTags(tags []string) ([]SeriesRef, error) {
	// Close holds closeMu while it drains workers and closes the catalog.
	// Taking it here keeps a preparation from creating series after its
	// files are gone.
	tbl.closeMu.Lock()
	defer tbl.closeMu.Unlock()

	if err := tbl.err(); err != nil {
		return nil, err
	}
	if tbl.kind != columncodec.Float64 {
		return nil, ErrPreparedNotFloat
	}
	for _, tag := range tags {
		if uint64(len(tag)) > maxSeriesName {
			return nil, ErrTagTooLong
		}
	}
	refs := make([]SeriesRef, len(tags))
	for i, tag := range tags {
		refs[i] = SeriesRef{tbl: tbl, s: tbl.resolveSeries(tag)}
	}
	return refs, nil
}

// PrepareTag resolves or creates one tag. It is the incremental form for a
// producer that discovers tags one at a time; use PrepareTags for a batch of
// new tags.
func (tbl *Table) PrepareTag(tag string) (SeriesRef, error) {
	tbl.closeMu.Lock()
	defer tbl.closeMu.Unlock()

	if err := tbl.err(); err != nil {
		return SeriesRef{}, err
	}
	if tbl.kind != columncodec.Float64 {
		return SeriesRef{}, ErrPreparedNotFloat
	}
	if uint64(len(tag)) > maxSeriesName {
		return SeriesRef{}, ErrTagTooLong
	}
	return SeriesRef{tbl: tbl, s: tbl.resolveSeries(tag)}, nil
}

// WriteBatchRefs 使用预解析的浮点序列句柄。句柄必须属于当前打开的表。
// 该入口与 WriteBatch 共用保留期、写入队列和发布流程。
func (tbl *Table) WriteBatchRefs(pts []RefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.Float64 {
		return ErrPreparedNotFloat
	}
	for i := range pts {
		if pts[i].Ref.tbl != tbl || pts[i].Ref.s == nil {
			return ErrInvalidSeriesRef
		}
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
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
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: pts[i].Ref.s, TS: pts[i].Timestamp, Word: math.Float64bits(pts[i].Value)})
	}
	tbl.acceptBatch(blk, len(pts))
	return nil
}

// WriteRef 用预解析句柄写一个点，是 WriteBatchRefs 的单点形式。
// 与 Write 一样，返回成功表示表已接收这个点；它不等待日志同步或刷出。
func (tbl *Table) WriteRef(ref SeriesRef, ts int64, value float64) error {
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.Float64 {
		return ErrPreparedNotFloat
	}
	if ref.tbl != tbl || ref.s == nil {
		return ErrInvalidSeriesRef
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	if limit := tbl.writeCutoff(); limit > 0 && ts < limit {
		return ErrExpired
	}
	if ts < 0 {
		return ErrNegativeTime
	}
	blk, err := tbl.reserveBatch(1, 0)
	if err != nil {
		return err
	}
	blk.pts = append(blk.pts, ingestPoint{s: ref.s, TS: ts, Word: math.Float64bits(value)})
	tbl.acceptBatch(blk, 1)
	return nil
}
