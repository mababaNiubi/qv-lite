package archive

// Seal stops appends before the merge starts reading. A flush already
// writing under mu finishes first. Do not detach a newer generation.
func (a *Store) Seal(pid uint64, path string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if f := a.active[pid]; f != nil && f.path == path {
		delete(a.active, pid)
	}
}

// Obsolete accounts for committed removals independently of reader lifetime.
// Called once per input while its merge pin still owns the physical span.
func (a *Store) Obsolete(ref Ref) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if s, ok := a.index[ref]; ok {
		f := s.file
		f.dead += HeaderSize + s.size
		a.consider(f)
	}
}

func (a *Store) consider(f *archiveFile) {
	// Charge relocation to dead space. Fully dead files need only Retire.
	if f.dead >= f.end-f.dead && f.dead < f.end {
		if a.sparse[f.pid] == nil {
			a.sparse[f.pid] = make(map[string]struct{})
		}
		a.sparse[f.pid][f.path] = struct{}{}
	} else {
		delete(a.sparse[f.pid], f.path)
		if len(a.sparse[f.pid]) == 0 {
			delete(a.sparse, f.pid)
		}
	}
}

// SparsePartitions is used before replay and worker startup.
func (a *Store) SparsePartitions() []uint64 {
	var ids []uint64
	for pid := range a.sparse {
		ids = append(ids, pid)
	}
	return ids
}

// TakeSparse consumes one maintenance request. A failed attempt can be
// rediscovered on reopen. No I/O or snapshot acquisition under the store lock.
func (a *Store) TakeSparse(pid uint64) (string, int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for path := range a.sparse[pid] {
		delete(a.sparse[pid], path)
		if len(a.sparse[pid]) == 0 {
			delete(a.sparse, pid)
		}
		if f := a.files[path]; f != nil {
			return path, f.dead
		}
	}
	return "", 0
}
