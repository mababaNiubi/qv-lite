package engine

import (
	"math"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
)

type row = memtable.Row
type seriesBuf = memtable.Buffer

// tableBuffer 把内存表与表引擎使用的 WAL 水位、封表时刻和刷出计时放在一起。
type tableBuffer struct {
	memtable.Table
	maxSeq    uint64
	created   time.Time
	sealedAt  int64
	sortNanos int64
}

func newMemtable() *tableBuffer {
	return &tableBuffer{created: time.Now()}
}

func (tbl *Table) newActiveMemtable() *tableBuffer {
	m := newMemtable()
	if tbl.write.budget != nil {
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
