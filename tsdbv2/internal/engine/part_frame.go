package engine

import (
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// readBuf carries frame and row-group scratch across the extents of one
// query. Merge cursors own separate buffers and bypass the query cache.
type readBuf struct {
	cache     *frameCache
	comp, raw []byte
	rows      qvp.Scratch
}

var readBufs = sync.Pool{New: func() any { return new(readBuf) }}

func borrowReadBuf(cache *frameCache) *readBuf {
	b := readBufs.Get().(*readBuf)
	b.cache = cache
	return b
}

func (b *readBuf) recycle() {
	b.cache = nil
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
	// The directory holds every frame's compressed length, so the end of
	// this frame is known: it is the next frame's offset, or the
	// directory's.
	end := p.dirOff
	if i+1 < len(p.foff) {
		end = p.foff[i+1]
	}
	n := end - off
	if n < qvp.FrameHeaderSize || n > 1<<20 {
		// Whole groups can cross the frame target. Reject impossible lengths
		// before growing the compressed read buffer.
		return nil, errCorrupt
	}
	if cap(b.comp) < int(n) {
		b.comp = make([]byte, n)
	}
	b.comp = b.comp[:n]
	if _, err := p.f.ReadAt(b.comp, off); err != nil {
		return nil, err
	}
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
