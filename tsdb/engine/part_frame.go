package engine

import (
	"io"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdb/qvp"
)

// seqReader 为合并游标在现有 io.ReaderAt 上提供有界顺序预读缓冲（不新增 OS 文件句柄，仍受归档句柄池管控）。
type seqReader struct {
	src      io.ReaderAt
	buf      []byte
	base     int64
	valid    int
	endLimit int64
}

func newSeqReader(src io.ReaderAt, endLimit int64, bufCap int) *seqReader {
	return &seqReader{
		src:      src,
		buf:      make([]byte, bufCap),
		endLimit: endLimit,
	}
}

func (s *seqReader) readAt(dst []byte, off int64) error {
	if s.valid > 0 && off >= s.base && off+int64(len(dst)) <= s.base+int64(s.valid) {
		copy(dst, s.buf[off-s.base:])
		return nil
	}
	if off < 0 || len(dst) > cap(s.buf) || off >= s.endLimit || s.endLimit-off < int64(len(dst)) {
		_, err := s.src.ReadAt(dst, off)
		return err
	}
	want := min(int64(cap(s.buf)), s.endLimit-off)
	n, err := s.src.ReadAt(s.buf[:want], off)
	if n >= len(dst) {
		s.base = off
		s.valid = n
		copy(dst, s.buf[:len(dst)])
		return nil
	}
	s.valid = 0
	if err == nil {
		return io.ErrUnexpectedEOF
	}
	return err
}

// readBuf 在单次查询访问多个 part 时复用压缩/解压帧和行组解码缓冲。
// 合并游标持有独立 readBuf 并置 cache=nil（绕过前台查询帧缓存），按需挂载有界 seqReader。
type readBuf struct {
	cache                   *frameCache
	seq                     *seqReader
	comp, raw               []byte
	rawGen                  uint64 // 多个查询游标共享 raw，每次可能覆写前推进
	rows                    qvp.Scratch
	samples                 []Sample // borrowed only after another nonempty source forces a merge
	sampleHint, sampleCount int
}

var readBufs = sync.Pool{New: func() any { return new(readBuf) }}

func borrowReadBuf(cache *frameCache) *readBuf {
	b := readBufs.Get().(*readBuf)
	b.cache = cache
	return b
}

func (b *readBuf) recycle() {
	b.cache = nil
	b.seq = nil
	b.rawGen = 0
	if b.sampleCount > 0 {
		b.sampleHint = b.sampleCount
		b.sampleCount = 0
	}
	if cap(b.comp) <= 1<<20 && cap(b.raw) <= qvp.FrameLimit {
		readBufs.Put(b)
	}
}

// frame 读取并解压第 i 帧（返回已通过 CRC32C 校验的原始帧载荷）。
// 目录中已保存每帧压缩长度，因此可用 foff[i+1]-foff[i] 一次 ReadAt 读完 13B 帧头和压缩载荷；
// 合并游标传入 b.cache=nil 绕过查询帧缓存，防止大合并冲掉热点查询。
func (p *part) frame(i int, b *readBuf) ([]byte, error) {
	if i < 0 || i >= len(p.foff) {
		return nil, errCorrupt
	}
	ref := partRef{ID: p.id, Partition: p.pid}
	if b.cache != nil {
		if raw, ok := b.cache.get(ref, i); ok {
			return raw, nil
		}
	}
	off := p.foff[i]
	if off < qvp.HeaderSize || off+qvp.FrameHeaderSize > p.dirOff {
		return nil, errCorrupt
	}
	// 目录保存了每帧压缩长度，因此帧尾就是下一帧起点（或目录起点）。
	end := p.dirOff
	if i+1 < len(p.foff) {
		end = p.foff[i+1]
	}
	n := end - off
	if n < qvp.FrameHeaderSize || n > 1<<20 {
		// 整组可能略超帧目标，但在扩张压缩读缓冲前先拒绝明显非法的帧长度。
		return nil, errCorrupt
	}
	if cap(b.comp) < int(n) {
		b.comp = make([]byte, n)
	}
	b.comp = b.comp[:n]
	if b.seq != nil {
		if err := b.seq.readAt(b.comp, off); err != nil {
			return nil, err
		}
	} else if _, err := p.f.ReadAt(b.comp, off); err != nil {
		return nil, err
	}
	// 解码失败也可能已经改写了工作区。缓存命中直接返回独立载荷，不推进代次。
	b.rawGen++
	raw, err := qvp.DecodeFrame(b.comp, b.raw, p.dec)
	if err != nil {
		return nil, err
	}
	b.raw = raw[:0:cap(raw)]
	if b.cache != nil {
		b.cache.add(ref, i, raw)
	}
	return raw, nil
}
