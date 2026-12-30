package engine

import (
	"sync"
	"sync/atomic"
)

// publicationProgress 将查询与下一批的解析、预算和队列唤醒分开。
// accepted 在接入锁内按批发布，其他字段由 mu 保护。成功发布独立更新，关闭和错误按
// ingest.mu → mu 的顺序更新，读者在返回到目录或快照前释放 mu。
type publicationProgress struct {
	accepted atomic.Uint64
	mu       sync.Mutex
	changed  *sync.Cond
	done     uint64
	lsn      uint64 // 与 done 在同一临界区发布，失败推进 done 时不产生新水位
	err      error
	failed   bool
}

// 调用方持有 ingest.mu。失败和中止也会推进 done，必须同时复制错误。
// 正常关闭仍等待目标排干；写线程失败则所有等待者都必须立即退出。
func (in *ingest) notifyPublicationLocked() {
	p := &in.publication
	p.mu.Lock()
	p.done, p.err, p.failed = max(p.done, in.done), in.err, in.fail != nil
	if p.changed != nil {
		p.changed.Broadcast()
	}
	p.mu.Unlock()
}

// 单写线程在完整块 WAL 和内存发布成功后推进读屏障。
// 接入预算、Flush 与关闭仍按原来的整轮 done 结算。
func (p *publicationProgress) advance(done, lsn uint64) {
	p.mu.Lock()
	p.done, p.lsn = done, lsn
	if p.changed != nil {
		p.changed.Broadcast()
	}
	p.mu.Unlock()
}

// 只捕获一次本表已接收前缀。即使查询其他测线，也要观察此前的 WAL 错误。
// acceptBatch 唤醒空闲写线程，忙碌写线程在下一轮取块前自行冻结 active。
// 查询无需抢接入锁推进小批，也不等待不断到来的新目标。
func (tbl *Table) waitPublication() error {
	_, err := tbl.publishedThrough()
	return err
}

func (tbl *Table) publishedThrough() (uint64, error) {
	p := &tbl.ingest.publication
	target := p.accepted.Load()
	p.mu.Lock()
	for p.done < target && !p.failed {
		if p.changed == nil {
			p.changed = sync.NewCond(&p.mu)
		}
		p.changed.Wait()
	}
	lsn, err := p.lsn, p.err
	p.mu.Unlock()
	return lsn, err
}
