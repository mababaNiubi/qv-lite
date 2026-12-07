package tsdbv2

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
			err = syncDir(dir)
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
					err = syncDir(filepath.Dir(r.file.Name()))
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
		if crc32c(body) != binary.LittleEndian.Uint32(data[pos+4:]) || json.Unmarshal(body, &d) != nil || !validCatalogName(d.Name) || d.ID <= r.lastID {
			return errCorrupt
		}
		if _, ok := r.entries[d.Name]; ok {
			return errCorrupt
		}
		if r.tables {
			_, kindErr := TableKind(d.Kind).codecKind()
			if kindErr != nil || d.Schema != sharedScalarSchema || d.Precision < 0 || d.Precision > maxScale || (d.Kind != string(FloatKind) && d.Precision != 0) || d.Partition <= 0 || len(d.Identity) != 0 {
				return fmt.Errorf("unsupported table definition %+v", d)
			}
		} else if d.Kind != "" || d.Schema != 0 || d.Precision != 0 || d.Partition != 0 || len(d.Identity) != 16 {
			return errCorrupt
		}
		r.entries[d.Name] = d
		r.lastID = d.ID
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

func (r *namedRegistry) publish(d catalogDefinition) error {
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
	// Ensure the child directory entry exists durably before publishing it.
	if err = syncDir(filepath.Dir(r.file.Name())); err == nil {
		if _, err = r.file.Write(buf); err == nil {
			err = r.file.Sync()
		}
	}
	if err != nil {
		r.failed = err
		return err
	}
	r.entries[d.Name] = d
	return nil
}
