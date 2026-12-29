package engine

import (
	"math"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/memtable"
)

// 本文件是对 internal/memtable 的轻量封装（tableBuffer），补充表引擎所需的 WAL 水位与封表计时字段。
//
// 生命周期：
//   active（tableWrite.active，允许边写边 Publish）
//     → sealed（挂入 snapshot.sealed 并入 flush.queue，只读等待刷盘）
//     → Detach（提交后解绑写缓存指针）
//     → writeRefs 归零（若启用 WriteBufferBytes，释放内存表预留额度）。

type row = memtable.Row
type seriesBuf = memtable.Buffer

// tableBuffer 把内存表与表引擎使用的 WAL 水位、封表时刻和排序耗时放在一起。
type tableBuffer struct {
	memtable.Table
	payloadBytes int64 // 字符串池正文，CapacityBytes 已包含字符串头
	// 以下字段仅在 statsMu 下访问，一代可被多个视图共用。
	views       int
	sealedBytes int64
	retired     bool
	liveRows    uint64    // 本次开表后发布的行，不含回放
	maxSeq      uint64    // 本表已覆盖的最高共享 WAL LSN（提交时作为 MANIFEST 水位）
	created     time.Time // 创建时刻，供 ageLoop 判断是否到达 FlushInterval
	sealedAt    int64     // 封表时刻（单调纳秒），供刷盘延迟探针使用
	sortNanos   int64     // 刷盘排序耗时累计
}

// sealCharge 仅计活动代。封存表和旧快照已经由写预算按引用计费，
// 不能再从新代的软阈值扣除，否则慢读者会不断触发小表。
func (m *tableBuffer) sealCharge(capacity int64) int64 {
	return capacity + m.payloadBytes
}

func (m *tableBuffer) addPayload(n int64) {
	m.payloadBytes += n
	m.Bytes += n
}

func newMemtable() *tableBuffer {
	return &tableBuffer{created: time.Now()}
}

func (tbl *Table) newActiveMemtable() *tableBuffer {
	m := newMemtable()
	if tbl.write.budget != nil {
		// 启用表级内存预算时，使用按预算缩放的 slotLimit，避免小预算被单块尾部槽位余量吃光。
		m.Table = memtable.New(tbl.write.budget.slotLimit)
	}
	return m
}

func floatRow(ts int64, value float64) row { return row{TS: ts, Word: math.Float64bits(value)} }

func (m *tableBuffer) append(s *series, ts int64, value float64) {
	m.RestoreFloat(&s.Series, ts, value)
}

func (m *tableBuffer) appendWord(s *series, ts int64, word uint64) {
	m.Restore(&s.Series, ts, word)
}
