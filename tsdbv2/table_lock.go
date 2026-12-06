package tsdbv2

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

var ErrTableInUse = errors.New("tsdbv2: table is already open")

// SERIES is never replaced. A separate descriptor retains ownership until
// all WAL, manifest and archive handles have closed, including on Open errors.
func acquireTable(dir string) (io.Closer, error) {
	path := filepath.Join(dir, "SERIES")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	owner, err := lockSeriesFile(f)
	if err != nil {
		_ = f.Close()
		return nil, &os.PathError{Op: "lock", Path: path, Err: err}
	}
	return owner, nil
}
