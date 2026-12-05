package tsdbv2

import (
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
)

type compressJob struct {
	writer *partWriter
	raw    []byte
	out    []byte
	done   chan struct{}
}

// One flush can write many partitions. Workers only compress bytes. The
// submitting goroutine writes completed frames in order across all writers.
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
	encoder := newFrameEncoder()
	defer encoder.Close()
	for job := range p.jobs {
		job.out = encoder.EncodeAll(job.raw, nil)
		close(job.done)
	}
}

// submit transfers ownership of raw until the frame has been written. At
// most cap(p.pending) full frames are in flight across all partitions.
func (p *compressPool) submit(w *partWriter, raw []byte) []byte {
	job := &compressJob{writer: w, raw: raw, done: make(chan struct{})}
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

func newFrameEncoder() *zstd.Encoder {
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderLevel(zstd.SpeedDefault),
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
		return codecNone
	}
	return codecZstd
}

func (s *partStore) compress(src, dst []byte) []byte {
	if s.noCompress {
		return src
	}
	enc := s.encoders.Get().(*zstd.Encoder)
	dst = enc.EncodeAll(src, dst)
	s.encoders.Put(enc)
	return dst
}
