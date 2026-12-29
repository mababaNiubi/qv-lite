package engine

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// StoreResources 是瞬时采样。容量不包括目录、Zstd、在途读结果及 GC 滞留。
type StoreResources struct {
	TableOpens                                               uint64 // 成功启动的累计表代数
	ActiveChargeBytes                                        int64  // 启用 StoreMemtableBytes 时的当前计费量
	OpenDatabases, ResidentTables, BusyTables, ClosingTables int
	MemtableBytes, CachedFrameBytes                          int64
	Evictions, EvictionErrors                                uint64
}

type residency struct {
	users atomic.Int64 // -1 表示已独占回收，之后永不恢复
	last  atomic.Int64
	done  chan struct{} // 回收开始时在 Database.mu 内安装
}

type resourceManager struct {
	opens               atomic.Uint64
	target              int64
	active              atomic.Int64
	max                 int
	idle                time.Duration
	start               time.Time
	mu                  sync.Mutex
	tables              map[*Table]struct{}
	pressure            atomic.Bool
	dbs                 atomic.Int64
	evictions, failures atomic.Uint64
	wake, stop, stopped chan struct{}
	frames              *framePool
}

func newResources(o Options) *resourceManager {
	g := &resourceManager{target: o.StoreMemtableBytes, max: o.MaxResidentTables, idle: o.TableIdleTimeout, start: time.Now(), tables: make(map[*Table]struct{})}
	if o.StoreFrameCacheBytes > 0 {
		g.frames = &framePool{limit: o.StoreFrameCacheBytes}
	}
	if g.max > 0 || g.idle > 0 || g.target > 0 {
		g.wake = make(chan struct{}, 1)
		g.stop = make(chan struct{})
		g.stopped = make(chan struct{})
		go g.loop()
	}
	return g
}

// 发布、封表和关表各自按整块差值结算。回放结束后在登记时计入。
func (t *Table) chargeActive(n int64) {
	if t.opts.StoreMemtableBytes <= 0 {
		return
	}
	g := t.opts.resources
	if g == nil {
		return
	}
	delta := n - t.activeCharge.Swap(n)
	if delta != 0 && g.active.Add(delta) > g.target && delta > 0 {
		g.signal()
	}
}

func (g *resourceManager) signal() {
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

// 在 d.mu 内登记启动成功的表。管理器绝不在持有 g.mu 时拿库锁或执行 I/O。
func (t *Table) register() {
	g := t.opts.resources
	if g == nil {
		return
	}
	t.statsMu.Lock()
	t.stats.ResidencyID = g.opens.Add(1)
	t.statsMu.Unlock()
	if g.wake != nil {
		t.use = &residency{}
		t.use.last.Store(time.Since(g.start).Nanoseconds())
	}
	g.mu.Lock()
	g.tables[t] = struct{}{}
	over := g.max > 0 && len(g.tables) > g.max
	if over {
		g.pressure.Store(true)
	}
	g.mu.Unlock()
	if g.target > 0 {
		t.write.mu.Lock()
		t.chargeActive(t.write.active.sealCharge(t.activeCapacity.Load()))
		t.write.mu.Unlock()
	}
	if over {
		g.signal()
	}
}

func (g *resourceManager) forget(t *Table) {
	if g == nil {
		return
	}
	g.mu.Lock()
	delete(g.tables, t)
	if len(g.tables) <= g.max {
		g.pressure.Store(false)
	}
	g.mu.Unlock()
}

func (t *Table) pin() bool {
	if t.use == nil {
		return true
	}
	for {
		n := t.use.users.Load()
		if n < 0 {
			return false
		}
		if t.use.users.CompareAndSwap(n, n+1) {
			return true
		}
	}
}
func (t *Table) unpin() {
	if t.use == nil {
		return
	}
	g := t.opts.resources
	t.use.last.Store(time.Since(g.start).Nanoseconds())
	t.unpinQuiet()
}

// 库级同步、压力刷出和监控不更新访问时间，避免冷表永久常驻。
func (t *Table) unpinQuiet() {
	if t.use == nil {
		return
	}
	g := t.opts.resources
	if t.use.users.Add(-1) == 0 && (g.pressure.Load() || g.active.Load() > g.target) {
		g.signal()
	}
}

func (g *resourceManager) loop() {
	defer close(g.stopped)
	var tick <-chan time.Time
	if g.idle > 0 {
		timer := time.NewTicker(g.idle)
		defer timer.Stop()
		tick = timer.C
	}
	for {
		select {
		case <-g.stop:
			return
		case <-tick:
		case <-g.wake:
		}
		g.sweep()
	}
}

func (g *resourceManager) sweep() {
	type candidate struct {
		t    *Table
		last int64
	}
	g.mu.Lock()
	list := make([]candidate, 0, len(g.tables))
	for t := range g.tables {
		if t.use.users.Load() == 0 {
			list = append(list, candidate{t, t.use.last.Load()})
		}
	}
	g.mu.Unlock()
	sort.Slice(list, func(i, j int) bool { return list[i].last < list[j].last })
	cutoff := time.Since(g.start).Nanoseconds() - int64(g.idle)
	for _, c := range list {
		select {
		case <-g.stop:
			return
		default:
		}
		t := c.t
		d := t.owner
		if !g.pressure.Load() && (g.idle == 0 || c.last > cutoff) {
			if g.active.Load() <= g.target {
				break
			}
			if t.activeCharge.Load() > 0 {
				d.flushForStore(t, c.last)
			}
			continue
		}
		d.mu.Lock()
		if d.closed || d.open[t.id] != t || t.use.last.Load() != c.last || !t.use.users.CompareAndSwap(0, -1) {
			d.mu.Unlock()
			continue
		}
		// 在检查时间和独占之间可能有一次完整访问。
		if t.use.last.Load() != c.last {
			t.use.users.Store(0)
			d.mu.Unlock()
			g.signal()
			continue
		}
		t.use.done = make(chan struct{})
		d.byName.Delete(t.identity.name)
		d.mu.Unlock()

		// 整块排干、刷盘、提交检查点并关闭文件。只有同表的新请求等待此代。
		err := t.close()
		d.mu.Lock()
		if err != nil {
			if d.retireErrors == nil {
				d.retireErrors = make(map[uint32]error)
			}
			d.retireErrors[t.id] = err
			d.journal.fail(err)
			g.failures.Add(1)
		} else {
			g.evictions.Add(1)
		}
		delete(d.open, t.id)
		g.forget(t)
		close(t.use.done)
		d.mu.Unlock()
	}
}

// Resources 读取本实例所有已打开库和表的占用，不打开冷表。
func (s *Store) Resources() StoreResources {
	g := s.opts.resources
	r := StoreResources{TableOpens: g.opens.Load(), ActiveChargeBytes: g.active.Load(), OpenDatabases: int(g.dbs.Load()), Evictions: g.evictions.Load(), EvictionErrors: g.failures.Load()}
	g.mu.Lock()
	tables := make([]*Table, 0, len(g.tables))
	for t := range g.tables {
		tables = append(tables, t)
	}
	g.mu.Unlock()
	r.ResidentTables = len(tables)
	for _, t := range tables {
		if t.use != nil {
			n := t.use.users.Load()
			if n < 0 {
				r.ClosingTables++
			} else if n > 0 {
				r.BusyTables++
			}
		}
		t.statsMu.Lock()
		r.MemtableBytes += t.activeCapacity.Load() + t.stats.Memtables.SealedBytes + t.stats.Memtables.RetainedBytes
		t.statsMu.Unlock()
		if c := t.frameStats; c != nil && g.frames == nil {
			r.CachedFrameBytes += int64(c.size())
		}
	}
	if p := g.frames; p != nil {
		p.mu.Lock()
		r.CachedFrameBytes = int64(p.used)
		p.mu.Unlock()
	}
	return r
}

// CloseDatabase 排干并释放一个命名库。旧库句柄及 SeriesRef 失效，
// 可以通过 Store.Database 重新打开。关库失败时保留错误直到关实例。
func (s *Store) CloseDatabase(name string) error {
	s.mu.Lock()
	def, ok := s.registry.entries[name]
	slot := s.open[def.ID]
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if !ok {
		return ErrCatalogNotFound
	}
	if slot == nil {
		return nil
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.closed {
		return ErrClosed
	}
	if slot.db == nil {
		return slot.err
	}
	slot.err = slot.db.close()
	slot.db = nil
	s.opts.resources.dbs.Add(-1)
	return slot.err
}

// closeTables 与正在进行的回收交接。d.closed 阻止新的回收或开表。
func (d *Database) closeTables() error {
	d.mu.Lock()
	tables := make([]*Table, 0, len(d.open))
	var waits []chan struct{}
	for _, t := range d.open {
		if t.use != nil && t.use.done != nil {
			waits = append(waits, t.use.done)
		} else {
			tables = append(tables, t)
		}
	}
	d.mu.Unlock()
	for _, ch := range waits {
		<-ch
	}
	var err error
	for _, t := range tables {
		err = errors.Join(err, t.close())
		d.opts.resources.forget(t)
	}
	d.mu.Lock()
	clear(d.open)
	d.mu.Unlock()
	return err
}

// 内存压力只刷出而不关表。关库先停止派发再等待任务退出。
// 不持有库锁等待刷盘，也不把后台任务算成用户访问。
func (d *Database) flushForStore(t *Table, last int64) {
	d.mu.Lock()
	if d.closed || d.open[t.id] != t || t.use.last.Load() != last || t.err() != nil || !t.use.users.CompareAndSwap(0, 1) {
		d.mu.Unlock()
		return
	}
	d.pressureJobs.Add(1)
	d.mu.Unlock()
	defer d.pressureJobs.Done()
	defer t.use.users.Add(-1)
	if t.activeCharge.Load() > 0 && t.opts.resources.active.Load() > t.opts.StoreMemtableBytes {
		if err := t.flushThrough(sealStore); err != nil {
			t.fail(err)
		}
	}
}

// Resources 供单库 Open 入口读取同样的实例统计。
func (db *DB) Resources() StoreResources { return db.store.Resources() }
