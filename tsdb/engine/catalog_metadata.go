package engine

import "encoding/hex"

// DatabaseIdentities 返回库名和稳定的库身份副本，不打开数据库。
func (s *Store) DatabaseIdentities() (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	out := make(map[string]string, len(s.registry.entries))
	for name, d := range s.registry.entries {
		out[name] = hex.EncodeToString(d.Identity)
	}
	return out, nil
}

// TableID 返回登记表内的编号。不同数据库的表编号可以相同。
func (d *Database) TableID(name string) (uint32, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return 0, ErrClosed
	}
	def, ok := d.registry.entries[name]
	if !ok {
		return 0, ErrCatalogNotFound
	}
	return def.ID, nil
}

// DatabaseIdentity 只读取指定库的登记信息，不打开冷库。
func (s *Store) DatabaseIdentity(name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", ErrClosed
	}
	d, ok := s.registry.entries[name]
	if !ok {
		return "", ErrCatalogNotFound
	}
	return hex.EncodeToString(d.Identity), nil
}

// SampleTags 按分片读取至多 limit 条已登记测线。结果无序，包含可能已无可见点的测线。
// 不建立全表快照，不保证两次读取返回相同的子集。
func (d *Database) SampleTags(name string, limit int) ([]string, error) {
	if limit < 1 {
		return nil, ErrQueryLimitExceeded
	}
	t, e := d.resolveExistingTable(name)
	if e != nil {
		return nil, e
	}
	defer t.unpin()
	out := make([]string, 0, min(limit, 64))
	for i := range t.series.shards {
		sh := &t.series.shards[i]
		sh.RLock()
		for tag := range sh.m {
			out = append(out, tag)
			if len(out) == limit {
				break
			}
		}
		sh.RUnlock()
		if len(out) == limit {
			break
		}
	}
	return out, nil
}
