package tsdb

import (
	"context"
)

// ─────────────────────────────────────────────────────────────────────
// point_iter.go —— 查询读路径：两相流式迭代
// ─────────────────────────────────────────────────────────────────────
//
// 一次单 tag 查询 = 「磁盘段(disk) + WAL」两个各自时间有序的源，先盘后 WAL
// 依次流式输出（历史 Query 的结果顺序），全程不物化全量结果：
//
//   - diskPointIter：按段迭代，块级「索引随机访问 vs 顺序扫描」二选一，逐块解压；
//   - walPointIter：缓冲模式读内存 chunk（惰性 tag 索引优先）；CloseBuffer 模式
//     按快照长度直接重读 WAL 文件；
//   - mergePointIter：对外流式接口（QueryIter），两相顺接 + 过滤/分页/超时；
//   - forEachQueryPoint：物化路径（Query/QueryAll/QueryWindow），把同一条流逐点
//     灌入 fn。
//
// 并发与快照语义（本文件的正确性根基）：
//
//   - 查询持有 table.locks.query.RLock（QueryIter 直到 Close；物化路径覆盖整个
//     walk），而 flushCache 在整段 flush（读 WAL → 编码 → 提交段 → 截断 WAL）
//     期间持有 locks.query.Lock。因此查询的快照与读取绝不会与段提交/WAL 截断
//     交错：快照里出现的文件在读取时必然仍存在且内容不变。
//   - WAL 快照在 ws.mutex 下拷贝（文件名 + 逻辑长度 + chunk 切片头），之后无锁
//     迭代：写路径只往已捕获长度之后追加，旋转/截断被 locks.query 排除。
//   - 段列表快照在段列表 RLock 下拷贝（RangeFromTime），flush 的提交/回滚持有
//     段列表写锁。
//   - CloseBuffer 模式下查询按快照中的「逻辑长度」读取文件，不会观察到并发
//     写者尚未完成的半条尾部记录（写路径先落盘、后更新长度，两者都在 ws.mutex
//     下，快照必然看到一致状态）。
//
// 超时与上限：ctx 每 ctxCheckMask+1 个点批量检查一次（摊薄逐点原子读）；
// QueryTimeout 在各入口派生 deadline；MaxQueryPoints 由调用方（table.go 的
// resultLimitFn）包装。所有迭代器错误粘滞：一旦出错，后续 next 直接返回该错。

// PointIter 是单 tag 查询的拉取式点流（对外接口）。
//
// 每个源内部按时间序输出：先磁盘段、后 WAL（历史 disk-then-WAL 的结果顺序）。
// 单调工作负载下合并流全局时间有序；WAL 中保留的乱序（晚到）数据可能在
// disk/WAL 交界处造成局部倒序，与流式重构前的行为一致。
//
// 迭代器持有表查询锁与它打开的 reader，调用方即使提前结束（limit 达成或 ctx
// 取消）也必须 Close。返回的 Point 按值传递且自包含（解码值拥有自己的内存），
// 下一次 Next 之后依然有效。
type PointIter interface {
	// Next 返回下一个命中点；ok=false 表示流已耗尽（或达到配置的 limit）。
	Next() (Point, bool, error)
	// Close 释放查询锁与迭代器持有的全部 reader。
	Close() error
}

// QueryOptions 限制一次查询。零值 = 不限。
type QueryOptions struct {
	// Limit 限制返回的点数（在 Offset 与条件过滤之后生效）。<=0 表示不限。
	Limit int
	// Offset 按时间序跳过前 Offset 个点再开始返回。只在 Limit>0 时有意义。
	Offset int64
}

// pointSource 是 disk/WAL 两侧共用的内部拉取接口，两个实现都按时间序输出点。
type pointSource interface {
	next() (Point, bool, error)
	close()
}

// ─── ctx 批量检查 ─────────────────────────────────────────────────────

// ctxCheckMask 控制 ctx 批量检查粒度：每 4096 次调用检查一次（逐点原子读在
// 1M 点规模下约多花 5-10ms），超时响应延迟 ≤ 一个检查周期（≈ 物化 4096 点）。
const ctxCheckMask = 4095

// 三个 next()（wal/disk/merge）都在逐点热路径上内联展开 ctx 批量检查：每
// ctxCheckMask+1 次调用检查一次 ctx 是否已取消/超时。必须保持内联 —— 抽成
// 独立函数实测每点慢约 1.4ns（该函数成本 89 超内联预算 80，编译器不会自动
// 内联）。

// ─── 流式消费（walk）─────────────────────────────────────────────────

// walkFiltered 是带条件过滤/offset/limit 的慢路径，disk/wal 两个源共用。
// 逐点要调用 evalCond（variant 比较）或走分页分支，分发开销可忽略，故可安全
// 经 pointSource 接口间接调用。
func walkFiltered(src pointSource, evalCond ConditionFilter, limit int, offset int64, emitted, skipped *int64, fn func(Point) bool) error {
	for {
		p, ok, err := src.next()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if evalCond != nil {
			ok, err := evalCond(p.V)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		if *skipped < offset {
			*skipped++
			continue
		}
		if limit > 0 && *emitted >= int64(limit) {
			return nil
		}
		*emitted++
		if !fn(p) {
			return nil
		}
	}
}

// walk 把 disk 源逐点送入 fn，应用条件过滤与 offset/limit。
//
// 无过滤/无分页的常见路径必须在具体类型上直调 next（不经过接口/泛型分发）：
// 泛型字典分发实测约 10.8ns/点、直调约 0.55ns/点（同进程微基准），1M 点查询
// 相差 ~10ms。这也是 disk/wal 两个 walk 快路径刻意重复的原因。
func (d *diskPointIter) walk(evalCond ConditionFilter, limit int, offset int64, emitted, skipped *int64, fn func(Point) bool) error {
	if evalCond == nil && limit <= 0 && offset <= 0 {
		// 热路径：无分支循环，next 直调（编译器可内联）。
		for {
			p, ok, err := d.next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if !fn(p) {
				return nil
			}
		}
	}
	return walkFiltered(d, evalCond, limit, offset, emitted, skipped, fn)
}

// walk 把 WAL 源逐点送入 fn，应用条件过滤与 offset/limit（与 disk 版本同构，
// 见其注释中关于快路径直调的理由）。
func (w *walPointIter) walk(evalCond ConditionFilter, limit int, offset int64, emitted, skipped *int64, fn func(Point) bool) error {
	if evalCond == nil && limit <= 0 && offset <= 0 {
		for {
			p, ok, err := w.next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if !fn(p) {
				return nil
			}
		}
	}
	return walkFiltered(w, evalCond, limit, offset, emitted, skipped, fn)
}

// ─── 两相合并（对外流式接口）────────────────────────────────────────

// mergePointIter 先流 disk 源、再流 WAL 源，沿途应用条件过滤、offset/limit 与
// ctx 取消。两个源各自时间有序，单调工作负载下合并流全局时间有序，与历史
// disk→WAL 结果顺序一致，且不物化结果。曾尝试逐点 k 路归并，结果型查询实测
// 回退（每点约 30ns 状态机开销），故两相改为首尾顺接。
type mergePointIter struct {
	a, b pointSource
	cur  pointSource // 当前源：a 耗尽后切 b
	done bool        // b 已耗尽（或 limit 达成）

	evalCond ConditionFilter
	ctx      context.Context
	ctxTick  int
	err      error

	limit   int
	offset  int64
	emitted int64
	skipped int64

	release func()             // 释放表查询锁（locks.query.RUnlock）
	cancel  context.CancelFunc // 可选：QueryTimeout 派生的 cancel
}

// next 返回下一个命中点；ok=false 表示流耗尽或达到 limit。
func (m *mergePointIter) next() (Point, bool, error) {
	for {
		if m.err != nil {
			return Point{}, false, m.err
		}
		if m.limit > 0 && m.emitted >= int64(m.limit) {
			return Point{}, false, nil // 达 limit：正常结束
		}
		if m.ctx != nil {
			if m.ctxTick&ctxCheckMask == 0 {
				if err := m.ctx.Err(); err != nil {
					m.err = err
					return Point{}, false, err
				}
			}
			m.ctxTick++
		}
		if m.cur == nil {
			m.cur = m.a // 首次调用：从 disk 源开始
		}
		p, ok, err := m.cur.next()
		if err != nil {
			m.err = err
			return Point{}, false, err
		}
		if !ok {
			// 当前源耗尽：disk 之后切 WAL；WAL 耗尽即整体结束。
			if m.cur == m.b || m.done {
				m.done = true
				return Point{}, false, nil
			}
			m.cur = m.b
			continue
		}
		if m.evalCond != nil {
			ok, err := m.evalCond(p.V)
			if err != nil {
				m.err = err
				return Point{}, false, err
			}
			if !ok {
				continue
			}
		}
		if m.skipped < m.offset {
			m.skipped++
			continue
		}
		m.emitted++
		return p, true, nil
	}
}

// close 依次释放两个源、表查询锁与 timeout cancel。
func (m *mergePointIter) close() {
	m.a.close()
	m.b.close()
	if m.release != nil {
		m.release()
		m.release = nil
	}
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
}

// Next 实现 PointIter。
func (m *mergePointIter) Next() (Point, bool, error) {
	return m.next()
}

// Close 实现 PointIter。
func (m *mergePointIter) Close() error {
	m.close()
	return nil
}
