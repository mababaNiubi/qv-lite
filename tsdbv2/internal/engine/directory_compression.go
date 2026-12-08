package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"

func (s *partStore) storeDirectory(d *qvp.Directory, compLens []int32) (stored []byte, rawLen uint32) {
	raw := qvp.EncodeDirectory(d, compLens)
	if s.noCompress || len(raw) < 1024 || len(raw) > qvp.DirectoryLimit {
		return raw, 0
	}
	compressed := s.compress(raw, nil, false)
	if len(compressed) >= len(raw) {
		return raw, 0
	}
	return compressed, uint32(len(raw))
}
