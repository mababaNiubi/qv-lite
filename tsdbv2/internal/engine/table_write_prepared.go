package engine

import (
	"errors"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// 本文件提供高频轮询同一批浮点 tag 时的预解析句柄快路径（PrepareTag(s) / WriteRef / WriteBatchRefs）。
//
// 职责与生命周期：
//   - SeriesRef 直接持有当前打开表内的 *series 指针，跳过每次写入时的 tag 哈希计算与 seriesCatalog 查找；
//     只支持浮点表，关表或重开后立即失效，严禁跨表/跨重启保存。
//   - PrepareTag(s) 持 closeMu，防止与 close() 并发在 SERIES 关闭后仍注册新序列。
//
// 关键限制与副作用：
//   - 若提前 Prepare 一批暂时不写的 tag，后续首个引用更大 sid 的写入块必须在 table_wal.go 中
//     按连续 ID 顺序补声明中间所有未写过的 tag 名称（否则恢复时 restoreSeriesNames 会因跳号报错），
//     可能一次性放大首个 WAL 块；一次性写入场景直接用 WriteBatch 更划算。

var (
	// ErrInvalidSeriesRef 拒绝零值句柄、跨表句柄以及关表/重开后的旧句柄。
	ErrInvalidSeriesRef = errors.New("tsdbv2: invalid or foreign series reference")
	// ErrPreparedNotFloat 拒绝在非浮点表上使用预解析句柄入口（其他类型请使用 ValueTable）。
	ErrPreparedNotFloat = errors.New("tsdbv2: prepared series writes require a float table")
)

// SeriesRef 是当前打开表内预解析的序列句柄（关表或重开后失效，零值无效）。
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

// PrepareTags 一次性校验整批 tag 合法性后，逐个解析或创建并返回供 WriteBatchRefs 使用的句柄。
func (tbl *Table) PrepareTags(tags []string) ([]SeriesRef, error) {
	// Close 持 closeMu 排干后台并关闭目录；此处加锁防止在 SERIES 关闭后继续创建新序列。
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

// PrepareTag 解析或创建单个 tag 的句柄，适合运行期逐个发现新测点的场景；批量预解析优先用 PrepareTags。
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

// WriteBatchRefs 使用预解析浮点句柄写入一批点；与 WriteBatch 共用 WAL 预算、过期线、接入队列与发布流程。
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
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

// WriteRef 是 WriteBatchRefs 的单点形式；返回 nil 只代表已入队，不代表已同步或已可见。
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
	tbl.acceptBatch(blk, 1, 0)
	return nil
}
