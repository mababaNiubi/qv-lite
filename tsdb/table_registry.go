package tsdb

import "sync"

// tagRegistry maps tags to their codes and owns one column per code.
//
// The tag dictionary (Meta) and the column slice are kept together because they
// must agree: every code Meta assigns has a column at index code-1. The ingest
// worker appends columns while a flush walks the slice by code, so both take
// the table's flush lock. The worker's own reads on its goroutine need no lock,
// because the worker is the only appender.
type tagRegistry struct {
	*Meta

	// schema is shared with every column, so it must stay at one address for
	// the table's lifetime.
	schema *TableInfo

	// Limits copied into each new column.
	maxSegmentSize         int64
	maxSegmentTimeInterval int64

	columns []*ssColumn

	flushMu *sync.Mutex
}

// newTagRegistry returns an empty registry; build loads its dictionary.
func newTagRegistry(schema *TableInfo, flushMu *sync.Mutex, maxSegmentSize, maxSegmentTimeInterval int64) *tagRegistry {
	return &tagRegistry{
		schema:                 schema,
		maxSegmentSize:         maxSegmentSize,
		maxSegmentTimeInterval: maxSegmentTimeInterval,
		columns:                make([]*ssColumn, 0),
		flushMu:                flushMu,
	}
}

// build loads the tag dictionary from dirPath and creates the column shell for
// every tag it holds. Columns start without encoders; a shell is created for a
// tag only when the tag first appears, so a large dictionary costs one small
// object per tag rather than a full encoder.
func (r *tagRegistry) build(dirPath string, tagCacheSlots int) error {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()
	meta, err := NewMeta(dirPath, tagCacheSlots)
	if err != nil {
		return err
	}
	r.Meta = meta
	r.columns = make([]*ssColumn, r.MaxPointDict)
	r.Meta.Range(func(k string, u tagCode) bool {
		// tag 编码 1 起始（addTag 自增），columns 数组 0 起始（columns[tag-1]）。
		r.columns[u-1] = r.newColumn(u)
		return true
	})
	return nil
}

// load resolves a tag to its code through the dictionary's hot cache.
func (r *tagRegistry) load(tag string) (tagCode, bool) {
	return r.Meta.Load(tag)
}

// resolve returns the code of tag, creating its column on first sight. hash is
// the tag's precomputed routing hash, which the dictionary's cache reuses.
func (r *tagRegistry) resolve(tag string, hash uint64) (tagCode, error) {
	if code, ok := r.Meta.loadHash(tag, hash); ok {
		return code, nil
	}
	return r.create(tag)
}

// create assigns the next tag code to tag and appends its column shell. It
// takes the flush lock because it extends the column slice that a concurrent
// flush iterates, and refuses to exceed the table's tag limit.
func (r *tagRegistry) create(tag string) (tagCode, error) {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	// Double-check: another goroutine may have created this tag while we waited.
	if code, ok := r.Meta.Load(tag); ok {
		return code, nil
	}

	if r.MaxPointDict == maxColumnTag {
		return 0, ErrorPointQuantityExceedsLimit
	}

	code, err := r.Meta.addTag(tag)
	if err != nil {
		return 0, err
	}
	for i := tagCode(len(r.columns)); i < code; i++ {
		r.columns = append(r.columns, r.newColumn(i+1))
	}
	return code, nil
}

// column returns the column for code. The caller guarantees that code is within
// [1, len(columns)).
func (r *tagRegistry) column(code tagCode) *ssColumn {
	return r.columns[code-1]
}

// newColumn creates the shell for one tag; see newSSColumn.
func (r *tagRegistry) newColumn(code tagCode) *ssColumn {
	return newSSColumn(code, r.schema, r.maxSegmentSize, r.maxSegmentTimeInterval)
}
