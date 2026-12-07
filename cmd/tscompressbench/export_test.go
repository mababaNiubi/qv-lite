package main

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestExportedFixturesRoundTrip(t *testing.T) {
	const rows, blocks, seed = 63, 2, 42
	wants := synthetic(rows, blocks, seed, func(string) bool { return true })
	dir := t.TempDir()
	path := filepath.Join(dir, "workloads.zip")
	if err := exportWorkloads(path, wants, rows, blocks, seed); err != nil {
		t.Fatal(err)
	}
	archive, err := zip.OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	data, err := fs.ReadFile(archive, "manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest fixtureManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Seed != seed || manifest.BlockRows != rows || manifest.Blocks != blocks || len(manifest.Workloads) != len(wants) {
		t.Fatal("manifest does not describe the exported inputs")
	}
	for i, entry := range manifest.Workloads {
		data, err := fs.ReadFile(archive, entry.File)
		if err != nil {
			t.Fatal(err)
		}
		if entry.SHA256 != fmt.Sprintf("%x", sha256.Sum256(data)) {
			t.Fatalf("%s: CSV digest differs", entry.Name)
		}
		csvPath := filepath.Join(dir, entry.File)
		if err := os.WriteFile(csvPath, data, 0600); err != nil {
			t.Fatal(err)
		}
		got, err := readCSV(csvPath, entry.Type, rows)
		if err != nil || len(got.blocks) != len(wants[i].blocks) {
			t.Fatalf("%s: got %d blocks, err %v", entry.Name, len(got.blocks), err)
		}
		for j, block := range got.blocks {
			if _, err := compare(wants[i].blocks[j].column, block.column, false); err != nil {
				t.Fatalf("%s block %d: %v", entry.Name, j, err)
			}
		}
	}
}
