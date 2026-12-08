package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// ErrWALSequence reports a gap or repetition in the uncommitted frame history.
var ErrWALSequence = errors.New("tsdbv2: discontinuous WAL history")

// ErrUnsupportedWALFormat reports a checksummed WAL version or live frame type
// the reader does not understand.
var ErrUnsupportedWALFormat = errors.New("tsdbv2: unsupported WAL format")

func IsSegmentName(name string) bool {
	if len(name) != 24 || !strings.HasSuffix(name, ".wal") {
		return false
	}
	seq, err := strconv.ParseUint(name[:20], 10, 64)
	return err == nil && name == SegmentName(seq)
}

// VisitFrame 接收一条已校验的帧，回调返回后读取缓冲可以复用。
type VisitFrame func(seq uint64, kind byte, data []byte) error

// Replay 在打开阶段重新遍历经过 Open 校验的完整帧。
// 调用方可以在回调中提交已恢复的前缀，日志回收要等回放结束。
func (w *Log) Replay(after uint64, limit int64, visit VisitFrame) error {
	scanner := Log{nextSeq: after + 1}
	var body []byte
	for _, segment := range w.segments {
		if segment.maxSeq <= after {
			continue
		}
		path := filepath.Join(w.dir, segment.name)
		info, err := scanner.scanSegment(path, after, limit, &body, visit)
		if err != nil {
			return fmt.Errorf("%s: %w", segment.name, err)
		}
		if info.good != info.size || info.last != segment.maxSeq {
			return fmt.Errorf("%s changed while replaying: %w", segment.name, disk.ErrCorrupt)
		}
	}
	if scanner.nextSeq != w.nextSeq {
		return ErrWALSequence
	}
	return nil
}

// Open 校验全部未覆盖历史，再修剪中断追加留下的尾部。
// 来自中间日志段的损坏会让打开失败，避免跳过未提交记录。
func Open(dir string, maxSize int64, watermark uint64, frameLimit int64, visit VisitFrame) (*Log, error) {
	entries, err := os.ReadDir(dir) // sorted by name, hence by segment number
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() && IsSegmentName(e.Name()) {
			names = append(names, e.Name())
		}
	}
	w := &Log{dir: dir, maxSize: maxSize, nextSeq: watermark + 1}
	type repair struct {
		path string
		keep int64 // zero removes an obsolete or incomplete empty segment
	}
	var repairs []repair
	var body []byte
	for i, name := range names {
		path := filepath.Join(dir, name)
		scan, err := w.scanSegment(path, watermark, frameLimit, &body, visit)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if (scan.good == 0 || scan.good < scan.size) && i != len(names)-1 {
			return nil, fmt.Errorf("%s at offset %d before %s: %w", name, scan.good, names[i+1], disk.ErrCorrupt)
		}
		if scan.good == 0 {
			repairs = append(repairs, repair{path, 0})
			continue
		}
		if scan.good == HeaderSize {
			first := scan.first
			if first > w.nextSeq && name == SegmentName(first) {
				return nil, fmt.Errorf("%s: %w: expected frame %d before segment %d", name, ErrWALSequence, w.nextSeq, first)
			}
			if first != w.nextSeq || name != SegmentName(w.nextSeq) {
				// A covered rotation in older V2 could leave a stale empty segment.
				repairs = append(repairs, repair{path, 0})
				continue
			}
		}
		w.segments = append(w.segments, walSegment{name: name, maxSeq: scan.last})
		if scan.good < scan.size {
			repairs = append(repairs, repair{path, scan.good})
		}
	}
	for _, r := range repairs {
		if r.keep == 0 {
			err = os.Remove(r.path)
		} else {
			err = os.Truncate(r.path, r.keep)
		}
		if err != nil {
			return nil, err
		}
	}
	if len(w.segments) == 0 {
		if err := w.create(w.nextSeq); err != nil {
			return nil, err
		}
		return w, nil
	}
	last := w.segments[len(w.segments)-1]
	w.f, err = os.OpenFile(filepath.Join(dir, last.name), os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if w.size, err = w.f.Seek(0, io.SeekEnd); err != nil {
		w.f.Close()
		return nil, err
	}
	w.dirty.Store(w.nextSeq-1 > watermark)
	return w, nil
}

type walScan struct {
	good, size  int64
	first, last uint64
}

// scanSegment validates a segment one frame at a time. Covered records need
// only CRC validation and never allocate their full payload.
func (w *Log) scanSegment(path string, watermark uint64, limit int64, body *[]byte, visit VisitFrame) (walScan, error) {
	f, err := os.Open(path)
	if err != nil {
		return walScan{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return walScan{}, err
	}
	scan := walScan{size: info.Size()}
	if scan.size < HeaderSize {
		return scan, nil
	}
	r := bufio.NewReader(f)
	var header [HeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return scan, err
	}
	if disk.CRC32C(header[:16]) != binary.LittleEndian.Uint32(header[16:]) {
		return scan, nil
	}
	if string(header[:4]) != walMagic || header[4] != walVersion {
		return scan, fmt.Errorf("%w: magic %q version %d", ErrUnsupportedWALFormat, header[:4], header[4])
	}
	scan.first = binary.LittleEndian.Uint64(header[8:])
	scan.good = HeaderSize
	var h [FrameHeaderSize]byte
	var checksumBuf [4096]byte
	for scan.size-scan.good >= FrameHeaderSize {
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return scan, err
		}
		n := int64(binary.LittleEndian.Uint32(h[:]))
		if n < 9 || n > scan.size-scan.good-8 {
			break
		}
		seq := binary.LittleEndian.Uint64(h[9:])
		tooLarge := n > int64(int(^uint(0)>>1)) || (limit > 0 && n > limit)
		wantCRC := binary.LittleEndian.Uint32(h[4:])
		if seq <= watermark || tooLarge {
			sum := disk.CRC32C(h[8:])
			for left := n - 9; left > 0; {
				chunk := checksumBuf[:min(left, int64(len(checksumBuf)))]
				if _, err := io.ReadFull(r, chunk); err != nil {
					return scan, err
				}
				sum = disk.ExtendCRC32C(sum, chunk)
				left -= int64(len(chunk))
			}
			if sum != wantCRC {
				break
			}
			if seq > watermark {
				return scan, fmt.Errorf("frame %d: %w (%d encoded bytes)", seq, ErrFrameTooLarge, n)
			}
		} else {
			if int(n) > cap(*body) {
				*body = make([]byte, int(n))
			}
			data := (*body)[:int(n)]
			copy(data, h[8:])
			if _, err := io.ReadFull(r, data[9:]); err != nil {
				return scan, err
			}
			if disk.CRC32C(data) != wantCRC {
				break
			}
			if seq != w.nextSeq {
				return scan, fmt.Errorf("%w: expected frame %d, found %d", ErrWALSequence, w.nextSeq, seq)
			}
			if err := visit(seq, h[8], data[9:]); err != nil {
				return scan, fmt.Errorf("frame %d: %w", seq, err)
			}
			w.nextSeq++
		}
		scan.last = max(scan.last, seq)
		scan.good += 8 + n
	}
	return scan, nil
}
