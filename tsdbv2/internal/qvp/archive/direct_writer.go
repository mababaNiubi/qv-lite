package archive

import (
	"bufio"
	"errors"
	"io"
	"os"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

const directWriteBufSize = 256 << 10

// DirectWriter 用于合并路径直写全新分区归档文件（p<pid>-<serial>.qvp），
// 消除超过 4 MiB 镜像溢盘 .qv-extent-*.tmp 再整份拷贝的双写开销。
//
// 生命周期与懒创建：
//   - 总长度 <= directWriteBufSize(256 KiB) 时留在内存 buf 中，Commit 时一次写完；
//     若调用方在 Commit 前放弃（如所有输入均已过期），不会创建空文件也不消耗 serial。
//   - 超过 256 KiB 时才短持 Store.mu 领取 serial，在锁外打开新文件并挂上 256 KiB bufio.Writer
//     （自动把相邻帧头与载荷合并成顺序大写入）。
//
// 掉电安全不变量（Commit 顺序不可颠倒）：
//  1. 刷空写缓冲；2. 回填 QVA1(32B) 与 QVP2(80B) 头；3. durable 时 fd.Sync()；
//  4. 关闭临时写句柄；5. durable 时 disk.SyncDir(dir)；6. 最后短持 Store.mu 登记进索引。
//
// 任意步骤失败或 Commit 前 Close() 都会先关句柄再删除未登记文件（兼容 Windows 锁语义）；
// Commit 成功后 Close() 为空操作，绝不误删已提交归档。
type DirectWriter struct {
	store     *Store
	ref       Ref
	buf       []byte
	file      *archiveFile
	f         *os.File
	bw        *bufio.Writer
	size      int64 // 总长度（包含开头预留的归档封套 HeaderSize）
	committed bool
}

// NewDirectWriter 为单个待提交数据区创建直写器（仅在需要落盘或 Commit 时才分配文件）。
func (a *Store) NewDirectWriter(ref Ref) *DirectWriter {
	return &DirectWriter{
		store: a,
		ref:   ref,
		buf:   make([]byte, HeaderSize, 512),
		size:  HeaderSize,
	}
}

func (w *DirectWriter) openFile() error {
	w.store.mu.Lock()
	w.store.serial++
	f := w.store.file(w.ref.Partition, w.store.serial)
	w.store.mu.Unlock()
	fd, err := os.OpenFile(f.path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	w.file, w.f = f, fd
	return nil
}

func (w *DirectWriter) Write(p []byte) (int, error) {
	if w.f == nil && w.size+int64(len(p)) <= directWriteBufSize {
		w.buf = append(w.buf, p...)
		w.size += int64(len(p))
		return len(p), nil
	}
	if w.f == nil {
		if err := w.openFile(); err != nil {
			return 0, err
		}
		w.bw = bufio.NewWriterSize(w.f, directWriteBufSize)
		if _, err := w.bw.Write(w.buf); err != nil {
			return 0, err
		}
		w.buf = nil
	}
	n, err := w.bw.Write(p)
	w.size += int64(n)
	return n, err
}

// PatchHeader 回填数据区正文头（归档封套由 Commit 填入偏移 0）。
func (w *DirectWriter) PatchHeader(p []byte) error {
	if int64(len(p)) > w.size-HeaderSize {
		return io.ErrShortWrite
	}
	if w.f == nil {
		copy(w.buf[HeaderSize:], p)
		return nil
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	_, err := w.f.WriteAt(p, HeaderSize)
	return err
}

// Commit 补齐归档封套、按掉电安全顺序同步并登记进 Store。
// activate 为 true 时把新文件设为该分区的活跃追加目标；分层合并（L1+）传 false，
// 避免后续 L0 刷盘追加进长寿合并文件而钉死已淘汰字节。
func (w *DirectWriter) Commit(durable, activate bool) (Span, error) {
	size := w.size - HeaderSize
	hdr := encodeArchiveHeader(w.ref, size)
	if w.f == nil {
		copy(w.buf[:HeaderSize], hdr)
		if err := w.openFile(); err != nil {
			return Span{}, err
		}
		n, err := w.f.Write(w.buf)
		w.buf = nil
		if err != nil || n != int(w.size) {
			if err == nil {
				err = io.ErrShortWrite
			}
			_ = w.Close()
			return Span{}, err
		}
	} else {
		if err := w.bw.Flush(); err != nil {
			_ = w.Close()
			return Span{}, err
		}
		if _, err := w.f.WriteAt(hdr, 0); err != nil {
			_ = w.Close()
			return Span{}, err
		}
	}
	if durable {
		if err := w.f.Sync(); err != nil {
			_ = w.Close()
			return Span{}, err
		}
	}
	f := w.f
	w.f, w.bw = nil, nil
	if err := f.Close(); err != nil {
		_ = os.Remove(w.file.path)
		w.file = nil
		return Span{}, err
	}
	if durable {
		if err := disk.SyncDir(w.store.dir); err != nil {
			_ = os.Remove(w.file.path)
			w.file = nil
			return Span{}, err
		}
	}
	af := w.file
	w.store.mu.Lock()
	w.store.retryRemovals()
	af.end = w.size
	af.extents = 1
	span := Span{file: af, off: HeaderSize, size: size}
	w.store.index[w.ref] = span
	w.store.files[af.path] = af
	if activate {
		w.store.active[w.ref.Partition] = af
	}
	w.committed = true
	w.store.mu.Unlock()
	return span, nil
}

// Close 清理未提交的临时写句柄和文件；已 Commit 的归档不会被删除。
func (w *DirectWriter) Close() error {
	w.buf = nil
	if w.committed {
		return nil
	}
	var closeErr, rmErr error
	if w.f != nil {
		closeErr = w.f.Close()
		w.f, w.bw = nil, nil
	}
	if w.file != nil {
		path := w.file.path
		w.file = nil
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			rmErr = err
		}
	}
	return errors.Join(closeErr, rmErr)
}
