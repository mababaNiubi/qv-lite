package tsdbv2

import (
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
	schemaRevision atomic.Uint32
	kind           columncodec.Kind
	root           string
	archives       *archiveStore
	cache          *frameCache
	nextID         atomic.Uint64
	decoder        *zstd.Decoder
	encoders       sync.Pool
	fastEncoders   sync.Pool
	durable        bool
	workers        int
	valueOptions   columncodec.Options
	noCompress     bool // raw-frame benchmark
}

func openPartStore(dir string, opts Options) (*partStore, error) {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(1<<20))
	if err != nil {
		return nil, err
	}
	s := &partStore{root: dir, decoder: dec, durable: opts.Sync == Synced, workers: opts.CompressWorkers}
	s.archives = newArchiveStore(filepath.Join(dir, "data"))
	s.cache = newFrameCache(opts.FrameCacheBytes)
	s.valueOptions = columncodec.Options{Strategy: columncodec.FrameTicks, Decimal: opts.FloatPrecision > 0, Places: uint8(opts.FloatPrecision)}
	s.encoders.New = func() any { return newFrameEncoder(zstd.SpeedDefault) }
	s.fastEncoders.New = func() any { return newFrameEncoder(zstd.SpeedFastest) }
	return s, nil
}

func (s *partStore) loosePath(ref partRef) string {
	return filepath.Join(partitionDir(s.root, ref.pid), partName(ref.id))
}

func (s *partStore) close() error {
	s.cache = nil
	s.decoder.Close()
	return s.archives.close()
}

// An old snapshot may still own files in a retired partition.
func (s *partStore) removeEmptyPartition(pid uint64) {
	os.Remove(partitionDir(s.root, pid))
}

func partName(id uint64) string { return strconv.FormatUint(id, 10) + ".part" }

func partitionDir(root string, pid uint64) string {
	return filepath.Join(root, "data", "p="+strconv.FormatUint(pid, 10))
}

func (s *partStore) newWriter(pid uint64, pool *compressPool) *partWriter {
	id := s.nextID.Add(1) - 1
	pw := &partWriter{store: s, pool: pool, pid: pid, id: id, image: newPartImage(s.archives.dir), groupRows: flushGroupRows}
	if s.kind == compoundDynamic || s.kind == compoundStructure {
		pw.schemaRevision = s.schemaRevision.Load()
	}
	pw.g = newGroupBuilder()
	pw.g.valueEncoder.kind = scalarKind(s.kind)
	if pw.g.valueEncoder.kind == columncodec.Float64 {
		pw.g.valueEncoder.options = s.valueOptions
	}
	pw.write(make([]byte, partHeaderSize)) // placeholder, written for real by finish
	return pw
}
