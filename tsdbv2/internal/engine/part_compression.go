package engine

import (
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

type compressJob struct {
	writer *partWriter
	raw    []byte
	out    []byte
	fast   bool
	done   chan struct{}
}

// 本文件实现单次刷盘或合并期间的并发帧压缩池 compressPool。
// 职责分工：工作协程只负责纯 CPU 的字节压缩；提交协程按提交顺序（FIFO）等待最老任务完成并写入各 partWriter，
// 保证多个分区共用压缩算力同时每个 part 的帧顺序严格不变。
// 并发限制：同一时刻跨所有分区最多只有 cap(pending)（= CompressWorkers）个完整未压缩帧在途。
type compressPool struct {
	jobs    chan *compressJob
	pending []*compressJob
	workers sync.WaitGroup
}

func (s *partStore) compressionPool() *compressPool {
	if s.workers <= 1 || s.noCompress {
		return nil
	}
	p := &compressPool{
		jobs:    make(chan *compressJob, s.workers),
		pending: make([]*compressJob, 0, s.workers),
	}
	for range s.workers {
		p.workers.Add(1)
		go p.worker()
	}
	return p
}

func (p *compressPool) worker() {
	defer p.workers.Done()
	for job := range p.jobs {
		job.out = job.writer.store.compress(job.raw, nil, job.fast)
		close(job.done)
	}
}

// submit 把 raw 的所有权暂交给工作协程直至该帧写盘完毕；返回可复用的空切片（达到并发上限时先写出队头）。
func (p *compressPool) submit(w *partWriter, raw []byte) []byte {
	job := &compressJob{writer: w, raw: raw, fast: w.fastFrame, done: make(chan struct{})}
	p.jobs <- job
	p.pending = append(p.pending, job)
	if len(p.pending) == cap(p.pending) {
		return p.writeOldest()
	}
	return nil
}

func (p *compressPool) writeOldest() []byte {
	job := p.pending[0]
	<-job.done
	job.writer.writeFrame(job.raw, job.out)
	p.pending = slices.Delete(p.pending, 0, 1)
	return job.raw[:0]
}

func (p *compressPool) drain() {
	for len(p.pending) > 0 {
		p.writeOldest()
	}
}

func (p *compressPool) close() {
	close(p.jobs)
	p.workers.Wait()
}

func newFrameEncoder(level zstd.EncoderLevel) *zstd.Encoder {
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderLevel(level),
		zstd.WithWindowSize(1<<20),
		zstd.WithLowerEncoderMem(true),
		zstd.WithZeroFrames(true),
	)
	if err != nil {
		panic("tsdbv2: zstd encoder: " + err.Error())
	}
	return enc
}

func (s *partStore) frameCodec() byte {
	if s.noCompress {
		return qvp.PlainFrame
	}
	return qvp.ZstdFrame
}

func (s *partStore) compress(src, dst []byte, fast bool) []byte {
	if s.noCompress {
		return src
	}
	pool := &s.encoders
	if fast {
		pool = &s.fastEncoders
	}
	enc := pool.Get().(*zstd.Encoder)
	dst = enc.EncodeAll(src, dst)
	pool.Put(enc)
	return dst
}
