package engine

import (
	"runtime"
	"sync/atomic"
)

// committedEntry 保存单条序列在已提交磁盘 part 中的缓存项。
// 当 boundOnly=true 时，row.Tms 只代表“已确认不超过该时间的上界”（未查到更晚值，或变长表不缓存正文字节）；
// 只有 boundOnly=false 时才可直接向读者返回 row 的精确值。
type committedEntry struct {
	row       wordSample
	boundOnly bool
}

// committedCache 用无锁 seq-lock 保存序列在某快照代次（commitGen）下的磁盘末值或上界：
//   - seq 为 0 表示空；奇数表示正有协程写入；偶数表示可读的一致状态。
//   - 读者在读取前后核对 seq 未变且仍为偶数即可确认数据一致，避免高频 QueryLatest 争抢互斥锁。
type committedCache struct {
	seq       atomic.Uint32
	boundOnly atomic.Bool
	TS        atomic.Int64
	val       atomic.Uint64
	gen       atomic.Uint64
}

func (c *committedCache) store(gen uint64, entry committedEntry) {
	for {
		seq := c.seq.Load()
		if seq&1 == 1 {
			runtime.Gosched()
			continue
		}
		if c.seq.CompareAndSwap(seq, seq|1) {
			c.TS.Store(entry.row.Tms)
			c.val.Store(entry.row.V)
			c.boundOnly.Store(entry.boundOnly)
			c.gen.Store(gen)
			c.seq.Store(seq + 2)
			return
		}
	}
}

func (c *committedCache) load(gen uint64) (committedEntry, bool) {
	for {
		seq := c.seq.Load()
		if seq == 0 {
			return committedEntry{}, false
		}
		if seq&1 == 1 {
			runtime.Gosched()
			continue
		}
		entry := committedEntry{
			row:       wordSample{Tms: c.TS.Load(), V: c.val.Load()},
			boundOnly: c.boundOnly.Load(),
		}
		cached := c.gen.Load()
		if c.seq.Load() == seq {
			return entry, gen == cached
		}
	}
}
