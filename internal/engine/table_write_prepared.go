package engine

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/qvp"
)

// 本文件提供高频轮询同一批 tag 时的预解析句柄快路径（PrepareTag(s) 覆盖全部 6 种表类型）
// 以及 Int / Bool / String / Value 原生零装箱批量写入。
//
// 职责与生命周期：
//   - SeriesRef 直接持有当前打开表内的 *series 指针，跳过每次写入时的 tag 哈希计算与 seriesCatalog 查找；
//     自动回收后按名称重绑，关库后失效，严禁跨表/跨重启保存。
//   - PrepareTag(s) 持 closeMu，防止与 close() 并发在 SERIES 关闭后仍注册新序列。
//
// 关键限制与副作用：
//   - 若提前 Prepare 一批暂时不写的 tag，后续首个引用更大 sid 的写入块必须在 table_wal.go 中
//     按连续 ID 顺序补声明中间所有未写过的 tag 名称（否则恢复时 restoreSeriesNames 会因跳号报错），
//     可能一次性放大首个 WAL 块；一次性写入场景直接用 WriteBatch 更划算。

// 关表时清空直达指针，仍在使用的句柄只需库、逻辑身份和原测线。
type tableIdentity struct {
	owner  *Database
	id     uint32
	name   string
	direct atomic.Pointer[Table]
}

func (r SeriesRef) valid(t *Table) bool {
	return r.s != nil && r.tbl != nil && (r.tbl == t.identity || (r.tbl.owner == t.owner && r.tbl.id == t.id))
}
func (r SeriesRef) seriesFor(t *Table) *series {
	if r.tbl == t.identity {
		return r.s
	}
	// 自动重开后按名称重绑，未写过的预注册 ID 可能已重新分配。
	return t.resolveSeries(r.s.Tag)
}

var (
	// ErrInvalidSeriesRef 拒绝零值句柄、跨表句柄以及关表/重开后的旧句柄。
	ErrInvalidSeriesRef = errors.New("tsdbv2: invalid or foreign series reference")
	// ErrPreparedNotFloat 拒绝在非浮点表上调用浮点专用 WriteRef / WriteBatchRefs。
	ErrPreparedNotFloat = errors.New("tsdbv2: prepared series writes require a float table")
)

// PrepareTags 一次性校验整批 tag 合法性后，逐个解析或创建并返回供 WriteBatchRefs 使用的句柄。
func (tbl *Table) PrepareTags(tags []string) ([]SeriesRef, error) {
	// Close 持 closeMu 排干后台并关闭目录；此处加锁防止在 SERIES 关闭后继续创建新序列。
	tbl.closeMu.Lock()
	defer tbl.closeMu.Unlock()

	if err := tbl.err(); err != nil {
		return nil, err
	}
	for _, tag := range tags {
		if uint64(len(tag)) > maxSeriesName {
			return nil, ErrTagTooLong
		}
	}
	refs := make([]SeriesRef, len(tags))
	for i, tag := range tags {
		refs[i] = SeriesRef{tbl: tbl.identity, s: tbl.resolveSeries(tag)}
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
	if uint64(len(tag)) > maxSeriesName {
		return SeriesRef{}, ErrTagTooLong
	}
	return SeriesRef{tbl: tbl.identity, s: tbl.resolveSeries(tag)}, nil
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
		if !pts[i].Ref.valid(tbl) {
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
		blk.pts = append(blk.pts, ingestPoint{s: pts[i].Ref.seriesFor(tbl), TS: pts[i].Timestamp, Word: math.Float64bits(pts[i].Value)})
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
	if !ref.valid(tbl) {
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
	blk.pts = append(blk.pts, ingestPoint{s: ref.seriesFor(tbl), TS: ts, Word: math.Float64bits(value)})
	tbl.acceptBatch(blk, 1, 0)
	return nil
}

// -----------------------------------------------------------------------------
// Int / Bool / String / Value 原生零装箱批量与句柄写入
// -----------------------------------------------------------------------------

func (tbl *Table) writeIntBatch(pts []IntPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.Int64 {
		return ErrTableKind
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	for i := range pts {
		if limit > 0 && pts[i].Timestamp < limit {
			return ErrExpired
		}
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(pts[i].Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
	}
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: tbl.resolveSeries(pts[i].Tag), TS: pts[i].Timestamp, Word: uint64(pts[i].Value)})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

func (tbl *Table) writeIntBatchRefs(pts []IntRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.Int64 {
		return ErrTableKind
	}
	for i := range pts {
		if !pts[i].Ref.valid(tbl) {
			return ErrInvalidSeriesRef
		}
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	for i := range pts {
		if limit > 0 && pts[i].Timestamp < limit {
			return ErrExpired
		}
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
	}
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: pts[i].Ref.seriesFor(tbl), TS: pts[i].Timestamp, Word: uint64(pts[i].Value)})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

func (tbl *Table) writeBoolBatch(pts []BoolPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.Bool {
		return ErrTableKind
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	for i := range pts {
		if limit > 0 && pts[i].Timestamp < limit {
			return ErrExpired
		}
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(pts[i].Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
	}
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		var w uint64
		if pts[i].Value {
			w = 1
		}
		blk.pts = append(blk.pts, ingestPoint{s: tbl.resolveSeries(pts[i].Tag), TS: pts[i].Timestamp, Word: w})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

func (tbl *Table) writeBoolBatchRefs(pts []BoolRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.Bool {
		return ErrTableKind
	}
	for i := range pts {
		if !pts[i].Ref.valid(tbl) {
			return ErrInvalidSeriesRef
		}
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	for i := range pts {
		if limit > 0 && pts[i].Timestamp < limit {
			return ErrExpired
		}
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
	}
	blk, err := tbl.reserveBatch(len(pts), 0)
	if err != nil {
		return err
	}
	for i := range pts {
		var w uint64
		if pts[i].Value {
			w = 1
		}
		blk.pts = append(blk.pts, ingestPoint{s: pts[i].Ref.seriesFor(tbl), TS: pts[i].Timestamp, Word: w})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}

func (tbl *Table) writeStringBatch(pts []StringPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.String {
		return ErrTableKind
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	size := int64(len(pts)) * (int64(unsafe.Sizeof(ingestPoint{})) + stringHeaderBytes)
	for i := range pts {
		if limit > 0 && pts[i].Timestamp < limit {
			return ErrExpired
		}
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(pts[i].Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
		if len(pts[i].Value) > MaxTextBytes {
			return ErrTextTooLong
		}
		size += int64(len(pts[i].Value))
	}
	blk, err := tbl.reserveBatch(len(pts), size)
	if err != nil {
		return err
	}
	for i := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: tbl.resolveSeries(pts[i].Tag), TS: pts[i].Timestamp})
		// 复制独立副本，避免队列/内存表/旧查询快照长期钉住调用方大底层缓冲。
		blk.texts = append(blk.texts, strings.Clone(pts[i].Value))
	}
	tbl.acceptBatch(blk, len(pts), size)
	return nil
}

func (tbl *Table) writeStringBatchRefs(pts []StringRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	if tbl.kind != columncodec.String {
		return ErrTableKind
	}
	for i := range pts {
		if !pts[i].Ref.valid(tbl) {
			return ErrInvalidSeriesRef
		}
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	size := int64(len(pts)) * (int64(unsafe.Sizeof(ingestPoint{})) + stringHeaderBytes)
	for i := range pts {
		if limit > 0 && pts[i].Timestamp < limit {
			return ErrExpired
		}
		if pts[i].Timestamp < 0 {
			return ErrNegativeTime
		}
		if len(pts[i].Value) > MaxTextBytes {
			return ErrTextTooLong
		}
		size += int64(len(pts[i].Value))
	}
	blk, err := tbl.reserveBatch(len(pts), size)
	if err != nil {
		return err
	}
	for i := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: pts[i].Ref.seriesFor(tbl), TS: pts[i].Timestamp})
		blk.texts = append(blk.texts, strings.Clone(pts[i].Value))
	}
	tbl.acceptBatch(blk, len(pts), size)
	return nil
}

func (tbl *Table) writeValueBatchRefs(pts []ValueRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	if err := tbl.err(); err != nil {
		return err
	}
	for i := range pts {
		if !pts[i].Ref.valid(tbl) {
			return ErrInvalidSeriesRef
		}
	}
	if err := tbl.waitWALBudget(); err != nil {
		return err
	}
	limit := tbl.writeCutoff()
	if tbl.kind == qvp.Structure {
		tbl.schemaGate.RLock()
		defer tbl.schemaGate.RUnlock()
	}
	if qvp.VariablePayload(tbl.kind) {
		values := make([]string, len(pts))
		schema := tbl.schema.Load()
		var encoder compoundEncoder
		var scratch []byte
		size := int64(len(pts)) * (int64(unsafe.Sizeof(ingestPoint{})) + stringHeaderBytes)
		for i, p := range pts {
			if limit > 0 && p.Timestamp < limit {
				return ErrExpired
			}
			if p.Timestamp < 0 {
				return ErrNegativeTime
			}
			var v string
			var err error
			if tbl.kind == columncodec.String {
				v, err = valueText(p.Value)
			} else {
				scratch, err = encoder.pack(schema, p.Value, scratch[:0])
				if err == nil {
					v = string(scratch)
				}
			}
			if err != nil {
				return fmt.Errorf("point %d: %w", i, err)
			}
			values[i] = v
			size += int64(len(v))
		}
		blk, err := tbl.reserveBatch(len(pts), size)
		if err != nil {
			return err
		}
		for i, p := range pts {
			blk.pts = append(blk.pts, ingestPoint{s: p.Ref.seriesFor(tbl), TS: p.Timestamp})
			v := values[i]
			if tbl.kind == columncodec.String {
				v = strings.Clone(v)
			}
			blk.texts = append(blk.texts, v)
		}
		tbl.acceptBatch(blk, len(pts), size)
		return nil
	}
	words := make([]uint64, len(pts))
	for i, p := range pts {
		if limit > 0 && p.Timestamp < limit {
			return ErrExpired
		}
		if p.Timestamp < 0 {
			return ErrNegativeTime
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
		blk.pts = append(blk.pts, ingestPoint{s: p.Ref.seriesFor(tbl), TS: p.Timestamp, Word: words[i]})
	}
	tbl.acceptBatch(blk, len(pts), 0)
	return nil
}
