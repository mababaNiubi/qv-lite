package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// A new table creates SERIES, then MANIFEST, then its first WAL. An
// interrupted first Open may leave an empty SERIES and empty directories.
// An existing table must never recreate missing metadata from an empty set.
func checkNewTable(missing string) error {
	dir := filepath.Dir(missing)
	required := func(found string) error {
		return fmt.Errorf("tsdbv2: found %s in an incomplete table: %w", found,
			&os.PathError{Op: "open", Path: missing, Err: os.ErrNotExist})
	}
	for _, name := range []string{"SERIES", "MANIFEST", "MANIFEST.tmp"} {
		if name == filepath.Base(missing) {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if name != "SERIES" || info.Size() != 0 {
			return required(name)
		}
	}
	for _, sub := range []string{"wal", "data"} {
		entries, err := os.ReadDir(filepath.Join(dir, sub))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, e := range entries {
			name := e.Name()
			if sub == "wal" {
				if wal.IsSegmentName(name) {
					return required(filepath.Join(sub, name))
				}
				continue
			}
			_, _, archive := archive.ParseName(name)
			if archive || (e.IsDir() && strings.HasPrefix(name, "p=")) {
				return required(filepath.Join(sub, name))
			}
		}
	}
	return nil
}
