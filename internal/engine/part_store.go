package engine

import (
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/qvp"
	"github.com/mababaNiubi/qv-lite/internal/qvp/archive"
)

const archiveHeaderSize = archive.HeaderSize

// partStore 持有一张表所有 part 共用的 QVP2 编码器池、Zstd 解码器、前台帧缓存与归档入口。
// 职责分工：MANIFEST 决定引擎认哪些 part；archive.Store 管理这些 part 所在的物理 .qvp 文件与句柄回收。
type partStore struct {
	schemaRevision atomic.Uint32
	kind           columncodec.Kind
	root           string
	archives       *archive.Store
	cache          *frameCache
	nextID         atomic.Uint64
	decoder        *zstd.Decoder
	encoders       sync.Pool
	fastEncoders   sync.Pool
	workers        int
	valueOptions   columncodec.Options
}

func openPartStore(dir string, opts Options) (*partStore, error) {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(1<<20))
	if err != nil {
		return nil, err
	}
	s := &partStore{root: dir, decoder: dec, workers: opts.CompressWorkers}
	s.archives = archive.New(filepath.Join(dir, "data"), qvp.HeaderSize+qvp.FooterSize, 0)
	s.cache = newFrameCache(opts.FrameCacheBytes)
	if s.cache != nil && opts.resources != nil {
		s.cache.pool = opts.resources.frames
	}
	s.valueOptions = columncodec.Options{Strategy: columncodec.FrameTicks, Decimal: opts.FloatPrecision > 0, Places: uint8(opts.FloatPrecision)}
	// NewGroup clears float options for all other physical types.
	// 无损列先尝试精确网格，失败后仅在修补编码实际更小时选用。
	if !s.valueOptions.Decimal {
		s.valueOptions.Strategy = columncodec.RepairFrameTicks
	}
	s.encoders.New = func() any { return newFrameEncoder(zstd.SpeedDefault) }
	s.fastEncoders.New = func() any { return newFrameEncoder(zstd.SpeedFastest) }
	return s, nil
}

func (s *partStore) close() error {
	if s.cache != nil {
		s.cache.clear()
	}
	s.cache = nil
	s.decoder.Close()
	return s.archives.Close()
}

func partName(id uint64) string { return strconv.FormatUint(id, 10) + ".part" }

func partitionDir(root string, pid uint64) string {
	return filepath.Join(root, "data", "p="+strconv.FormatUint(pid, 10))
}

// storeDirectory 编码稀疏行组目录。
// 仅在原始长度处于 [1 KiB, 1 MiB]（解码器解压上限）且 Zstd 默认档压缩后严格变小时才存压缩字节；
// 返回 rawLen=0 表示原样存储。
func (s *partStore) storeDirectory(d *qvp.Directory, compLens []int32) (stored []byte, rawLen uint32) {
	raw := qvp.EncodeDirectory(d, compLens)
	if len(raw) < 1024 || len(raw) > qvp.DirectoryLimit {
		return raw, 0
	}
	compressed := s.compress(raw, nil, false)
	if len(compressed) >= len(raw) {
		return raw, 0
	}
	return compressed, uint32(len(raw))
}

func (s *partStore) newWriter(pid uint64, pool *compressPool) *partWriter {
	return s.initPartWriter(pid, pool, false, true)
}

func (s *partStore) newMergedWriter(pid uint64, pool *compressPool, activate bool) *partWriter {
	return s.initPartWriter(pid, pool, true, activate)
}

func (s *partStore) initPartWriter(pid uint64, pool *compressPool, merged, activate bool) *partWriter {
	id := s.nextID.Add(1) - 1
	pw := &partWriter{store: s, pool: pool, pid: pid, id: id, merged: merged, activateArchive: activate, groupRows: qvp.FlushGroupRows}
	if merged {
		pw.groupRows = qvp.MergeGroupRows
		pw.direct = s.archives.NewDirectWriter(partRef{ID: id, Partition: pid})
	} else {
		pw.image = s.archives.NewImage()
	}
	if s.kind == qvp.Dynamic || s.kind == qvp.Structure {
		pw.schemaRevision = s.schemaRevision.Load()
	}
	pw.g = qvp.NewGroup(s.kind, s.valueOptions)
	pw.write(make([]byte, qvp.HeaderSize)) // 文件头占位，由 finish 算完目录与校验后回填
	return pw
}
