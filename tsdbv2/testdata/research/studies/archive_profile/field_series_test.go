package tsdbv2

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Audit the closed catalog without invoking recovery. Every tag in the
// source is expected to have at least one observation in this cohort.
type fieldCatalog struct {
	Series, LabelBytes, FileBytes int
}

func readFieldCatalog(t *testing.T, path string, source *profileData) fieldCatalog {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	wanted := make(map[string]bool, len(source.tags))
	for i, name := range source.tags {
		if len(source.series[i]) == 0 {
			t.Fatal("tag without an observation", name)
		}
		wanted[name] = true
	}
	ids := make([]bool, len(source.tags))
	stats := fieldCatalog{FileBytes: len(raw)}
	for len(raw) > 0 {
		if len(raw) < 12 {
			t.Fatal("short catalog record")
		}
		n := int(binary.LittleEndian.Uint32(raw))
		if n < 4 || n > len(raw)-8 {
			t.Fatal("catalog record length", n)
		}
		body := raw[8 : 8+n]
		id := binary.LittleEndian.Uint32(body)
		tag := string(body[4:])
		if crc32c(body) != binary.LittleEndian.Uint32(raw[4:]) || uint64(id) >= uint64(len(ids)) || ids[id] || !wanted[tag] {
			t.Fatal("invalid catalog record", id)
		}
		ids[id] = true
		delete(wanted, tag)
		stats.Series++
		stats.LabelBytes += len(tag)
		raw = raw[8+n:]
	}
	if len(wanted) != 0 || stats.LabelBytes+12*stats.Series != stats.FileBytes {
		t.Fatal("catalog did not reconcile", stats)
	}
	return stats
}

func TestFieldSeriesCatalog(t *testing.T) {
	names := os.Getenv("QV_FIELD_COHORTS")
	if names == "" {
		t.Skip("run field_series.py")
	}
	for _, name := range strings.Split(names, ",") {
		t.Run(name, func(t *testing.T) {
			switch name {
			case "bdg-2016-01", "bdg-2016-q1", "ghcn-2024-01", "ghcn-2024-q1":
			default:
				t.Fatal("unknown field cohort")
			}
			d := panelData(t, name)
			job := filepath.Join(os.Getenv("QV_PROFILE_OUTPUT"), name)
			if err := os.Mkdir(job, 0755); err != nil {
				t.Fatal(err)
			}
			dbPath := filepath.Join(job, "db")
			r := measureProfile(t, name, d, 8192, dbPath)
			catalog := readFieldCatalog(t, filepath.Join(dbPath, "SERIES"), d)
			receipt := struct {
				Name    string
				Checked int
				Catalog fieldCatalog
				Layout  struct {
					Parts        int
					ArchiveBytes int64
				}
			}{Name: name, Checked: r.Checked, Catalog: catalog}
			receipt.Layout.Parts, receipt.Layout.ArchiveBytes = r.Layout.Parts, r.Layout.ArchiveBytes
			if receipt.Checked != len(d.points) || catalog.Series != len(d.tags) {
				t.Fatal("incomplete verification")
			}
			b, err := json.MarshalIndent(receipt, "", "  ")
			if err == nil {
				err = os.WriteFile(filepath.Join(job, "verified.json"), b, 0644)
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
