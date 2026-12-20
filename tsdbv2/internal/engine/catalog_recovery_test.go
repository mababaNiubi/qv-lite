package engine

import (
	"strings"
	"testing"
)

func TestSeriesSurviveIncrementalReopens(t *testing.T) {
	for _, tc := range []struct {
		name string
		tags []string
	}{
		{"short", []string{"rack/a", "rack/b", "rack/c"}},
		{"long", []string{strings.Repeat("测", 1366), strings.Repeat("x", 8192), "tail"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1}
			for round := 0; round <= len(tc.tags); round++ {
				db, err := openTestTable(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				for i, tag := range tc.tags[:round] {
					want := Sample{int64(i), float64(i + 1)}
					rows, err := db.Query(tag, 0, int64(round))
					if err != nil || len(rows) != 1 || rows[0] != want {
						t.Fatalf("reopen %d, tag %d: got %v, %v, want %v", round, i, rows, err, want)
					}
				}
				if round < len(tc.tags) {
					if err := db.Write(tc.tags[round], int64(round), float64(round+1)); err != nil {
						t.Fatal(err)
					}
				}
				if round == 1 {
					if err := db.Sync(); err != nil {
						t.Fatal(err)
					}
					db.abandon() // exercise appending a new name before WAL replay
				} else if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
