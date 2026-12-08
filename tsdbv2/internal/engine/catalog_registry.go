package engine

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

var (
	ErrCatalogName     = errors.New("tsdbv2: invalid catalog name")
	ErrCatalogExists   = errors.New("tsdbv2: catalog name already exists")
	ErrCatalogNotFound = errors.New("tsdbv2: catalog name not found")
)

type catalogDefinition struct {
	ID        uint32        `json:"id"`
	Name      string        `json:"name"`
	Kind      string        `json:"kind,omitempty"` // logical table type; Schema identifies its format revision
	Schema    uint32        `json:"schema,omitempty"`
	Precision int           `json:"precision,omitempty"`
	Partition time.Duration `json:"partition_ns,omitempty"`
	Identity  []byte        `json:"identity,omitempty"` // database identity in the parent catalog and TABLES header
	Fields    []Field       `json:"fields,omitempty"`   // initial table definition
	Added     []Field       `json:"added,omitempty"`    // DDL delta for an existing structure
}

// The catalog doubles as the ownership lock. Only DDL appends to it.
type namedRegistry struct {
	file    *os.File
	owner   io.Closer
	entries map[string]catalogDefinition
	lastID  uint32
	tables  bool
	failed  error
}

func validCatalogName(name string) bool {
	return name != "" && name != "." && name != ".." && utf8.ValidString(name) && !strings.ContainsAny(name, "/\\\x00")
}

func openNamedRegistry(dir, name string, create bool, parent *catalogDefinition) (*namedRegistry, error) {
	path := filepath.Join(dir, name)
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return nil, err
	}
	owner, err := lockSeriesFile(f)
	if err != nil {
		f.Close()
		return nil, &os.PathError{Op: "lock", Path: path, Err: err}
	}
	r := &namedRegistry{file: f, owner: owner, entries: make(map[string]catalogDefinition), tables: name == "TABLES"}
	header := "QVDB0001"
	if r.tables {
		id := binary.LittleEndian.AppendUint32([]byte("QVTB0001"), parent.ID)
		id = append(id, parent.Identity...)
		header = string(binary.LittleEndian.AppendUint32(id, crc32c(id)))
	}
	if create {
		if _, err = f.WriteString(header); err == nil {
			err = f.Sync()
		}
		if err == nil {
			err = disk.SyncDir(dir)
		}
	} else {
		err = r.read(header)
	}
	if err != nil {
		owner.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

func (r *namedRegistry) read(header string) error {
	data, err := io.ReadAll(r.file)
	if err != nil {
		return err
	}
	if len(data) < len(header) || string(data[:len(header)]) != header {
		// A crash can leave just the first catalog's incomplete header. No
		// database can have been published before this header was synced.
		if !r.tables && len(data) < len(header) && bytes.HasPrefix([]byte(header), data) {
			entries, scanErr := os.ReadDir(filepath.Dir(r.file.Name()))
			if scanErr != nil {
				return scanErr
			}
			if len(entries) == 1 && entries[0].Name() == "CATALOG" {
				if _, err = r.file.WriteString(header[len(data):]); err == nil {
					err = r.file.Sync()
				}
				if err == nil {
					err = disk.SyncDir(filepath.Dir(r.file.Name()))
				}
				return err
			}
		}
		return errCorrupt
	}
	pos := len(header)
	// Protect the length separately so corruption in a complete header
	// cannot masquerade as an interrupted append and hide later names.
	const frameHeader = 12
	for len(data)-pos >= frameHeader {
		if crc32c(data[pos:pos+8]) != binary.LittleEndian.Uint32(data[pos+8:]) {
			return errCorrupt
		}
		n := uint64(binary.LittleEndian.Uint32(data[pos:]))
		if n > uint64(len(data)-pos-frameHeader) {
			break
		}
		body := data[pos+frameHeader : pos+frameHeader+int(n)]
		var d catalogDefinition
		if crc32c(body) != binary.LittleEndian.Uint32(data[pos+4:]) || json.Unmarshal(body, &d) != nil || !validCatalogName(d.Name) {
			return errCorrupt
		}
		if err = r.restoreDefinition(d); err != nil {
			return err
		}
		pos += frameHeader + len(body)
	}
	if pos < len(data) {
		if err = r.file.Truncate(int64(pos)); err != nil {
			return err
		}
		if _, err = r.file.Seek(int64(pos), io.SeekStart); err != nil {
			return err
		}
		return r.file.Sync()
	}
	return nil
}

// The child directory and its initial metadata are durable before its name
// is published. An interrupted creation can leave an unlisted directory;
// skip that ID even after a restart, so old data never gains a new owner.
func (r *namedRegistry) allocate(dir, prefix, name string) (catalogDefinition, string, error) {
	if r.failed != nil {
		return catalogDefinition{}, "", r.failed
	}
	if !validCatalogName(name) {
		return catalogDefinition{}, "", ErrCatalogName
	}
	if _, ok := r.entries[name]; ok {
		return catalogDefinition{}, "", ErrCatalogExists
	}
	for r.lastID < math.MaxUint32 {
		r.lastID++
		path := catalogChild(dir, prefix, r.lastID)
		err := os.Mkdir(path, 0755)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			return catalogDefinition{}, "", err
		}
		return catalogDefinition{ID: r.lastID, Name: name}, path, nil
	}
	return catalogDefinition{}, "", errors.New("tsdbv2: exhausted catalog IDs")
}

func catalogChild(dir, prefix string, id uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%s-%d", prefix, id))
}

func (r *namedRegistry) restoreDefinition(d catalogDefinition) error {
	old, exists := r.entries[d.Name]
	if len(d.Added) > 0 {
		if !r.tables || !exists || old.Kind != string(StructureKind) || old.ID != d.ID || old.Schema == math.MaxUint32 || d.Schema != old.Schema+1 || d.Kind != "" || len(d.Fields) > 0 || d.Precision != 0 || d.Partition != 0 || len(d.Identity) != 0 {
			return errCorrupt
		}
		next, err := extendFields(old.Fields, d.Added, d.Schema)
		if err != nil {
			return err
		}
		old.Fields, old.Schema = next, d.Schema
		r.entries[d.Name] = old
		return nil
	}
	if exists || d.ID <= r.lastID {
		return errCorrupt
	}
	if r.tables {
		kind := TableKind(d.Kind)
		_, kindErr := kind.codecKind()
		if kindErr != nil || d.Schema != sharedScalarSchema || d.Precision < 0 || d.Precision > maxManagedPrecision || (kind != FloatKind && d.Precision != 0) || d.Partition <= 0 || len(d.Identity) != 0 || (kind != StructureKind && len(d.Fields) != 0) {
			return fmt.Errorf("unsupported table definition %d (%s)", d.ID, d.Kind)
		}
		if kind == StructureKind {
			fields, err := extendFields(nil, d.Fields, d.Schema)
			if err != nil {
				return err
			}
			d.Fields = fields
		}
	} else if d.Kind != "" || d.Schema != 0 || d.Precision != 0 || d.Partition != 0 || len(d.Identity) != 16 || len(d.Fields) != 0 {
		return errCorrupt
	}
	r.entries[d.Name] = d
	r.lastID = d.ID
	return nil
}

func (r *namedRegistry) publish(d catalogDefinition) error {
	// The new child's directory entry must be durable before its name.
	if err := disk.SyncDir(filepath.Dir(r.file.Name())); err != nil {
		r.failed = err
		return err
	}
	if err := r.appendRecord(d); err != nil {
		return err
	}
	r.entries[d.Name] = d
	return nil
}

func (r *namedRegistry) extend(name string, rev uint32, add, merged []Field) error {
	d := r.entries[name]
	if err := r.appendRecord(catalogDefinition{ID: d.ID, Name: name, Schema: rev, Added: add}); err != nil {
		return err
	}
	d.Fields, d.Schema = merged, rev
	r.entries[name] = d
	return nil
}

func (r *namedRegistry) appendRecord(d catalogDefinition) error {
	if r.failed != nil {
		return r.failed
	}
	body, err := json.Marshal(d)
	if err != nil {
		return err
	}
	if uint64(len(body)) > math.MaxUint32 {
		return ErrCatalogName
	}
	buf := binary.LittleEndian.AppendUint32(nil, uint32(len(body)))
	buf = binary.LittleEndian.AppendUint32(buf, crc32c(body))
	buf = binary.LittleEndian.AppendUint32(buf, crc32c(buf))
	buf = append(buf, body...)
	if _, err = r.file.Write(buf); err == nil {
		err = r.file.Sync()
	}
	if err != nil {
		r.failed = err
		return err
	}
	return nil
}
