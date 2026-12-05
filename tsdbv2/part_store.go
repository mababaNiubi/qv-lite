package tsdbv2

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

// partStore owns the files and compression resources shared by flush,
// merge and recovery. The manifest decides which of these files are live.
type partStore struct {
	root         string
	nextID       atomic.Uint64
	decoder      *zstd.Decoder
	encoders     sync.Pool
	durable      bool
	workers      int
	valueOptions columncodec.Options
	noCompress   bool // raw-frame benchmark
}

func openPartStore(dir string, opts Options) (*partStore, error) {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
	if err != nil {
		return nil, err
	}
	s := &partStore{root: dir, decoder: dec, durable: opts.Sync == Synced, workers: opts.CompressWorkers}
	s.valueOptions = columncodec.Options{Decimal: opts.FloatPrecision > 0, Places: uint8(opts.FloatPrecision)}
	s.encoders.New = func() any { return newFrameEncoder() }
	return s, nil
}

func (s *partStore) path(ref partRef) string {
	return filepath.Join(partitionDir(s.root, ref.pid), partName(ref.id))
}

func (s *partStore) close() { s.decoder.Close() }

// An old snapshot may still own files in a retired partition.
func (s *partStore) removeEmptyPartition(pid uint64) {
	os.Remove(partitionDir(s.root, pid))
}

func (s *partStore) discardUnpublished(p *part) error {
	if err := p.close(); err != nil {
		return err
	}
	if err := os.Remove(p.path); err != nil {
		return err
	}
	s.removeEmptyPartition(p.pid)
	return nil
}

func partName(id uint64) string { return strconv.FormatUint(id, 10) + ".part" }

func partitionDir(root string, pid uint64) string {
	return filepath.Join(root, "data", "p="+strconv.FormatUint(pid, 10))
}

func (s *partStore) newWriter(pid uint64, pool *compressPool) (*partWriter, error) {
	id := s.nextID.Add(1) - 1
	dir := partitionDir(s.root, pid)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, partName(id)+".tmp")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	pw := &partWriter{store: s, pool: pool, pid: pid, id: id, path: path, f: f, w: bufio.NewWriterSize(f, 256<<10)}
	pw.raw = make([]byte, 0, 2*defaultFrameRaw)
	pw.g = newGroupBuilder()
	pw.g.valueEncoder.options = s.valueOptions
	pw.write(make([]byte, partHeaderSize)) // placeholder, written for real by finish
	return pw, nil
}
