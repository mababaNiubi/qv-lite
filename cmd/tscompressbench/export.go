package main

import (
	"archive/zip"
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
)

type fixtureManifest struct {
	Version   int              `json:"version"`
	Seed      uint64           `json:"seed"`
	BlockRows int              `json:"block_rows"`
	Blocks    int              `json:"blocks"`
	Workloads []fixtureArchive `json:"workloads"`
}

type fixtureArchive struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	File   string `json:"file"`
	Rows   int    `json:"rows"`
	SHA256 string `json:"csv_sha256"`
}

func exportWorkloads(path string, workloads []workload, rows, blocks int, seed uint64) (err error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(path)
		}
	}()
	archive := zip.NewWriter(file)
	defer func() {
		if closeErr := archive.Close(); err == nil {
			err = closeErr
		}
	}()
	manifest := fixtureManifest{Version: 1, Seed: seed, BlockRows: rows, Blocks: blocks}
	for _, workload := range workloads {
		name := workload.name + ".csv"
		entry, err := archive.Create(name)
		if err != nil {
			return err
		}
		digest := sha256.New()
		writer := bufio.NewWriter(io.MultiWriter(entry, digest))
		for _, block := range workload.blocks {
			if err := writeFixtureCSV(writer, block.column); err != nil {
				return err
			}
		}
		if err := writer.Flush(); err != nil {
			return err
		}
		typeName := [...]string{"", "ts", "int", "float", "bool", "string"}[workload.blocks[0].kind]
		manifest.Workloads = append(manifest.Workloads, fixtureArchive{
			Name: workload.name, Type: typeName, File: name, Rows: rows * blocks,
			SHA256: fmt.Sprintf("%x", digest.Sum(nil)),
		})
	}
	entry, err := archive.Create("manifest.json")
	if err != nil {
		return err
	}
	enc := json.NewEncoder(entry)
	enc.SetIndent("", "  ")
	return enc.Encode(manifest)
}

func writeFixtureCSV(w *bufio.Writer, c column) error {
	for i := 0; i < c.rows(); i++ {
		var field string
		if !c.isValid(i) {
			field = `\N`
		} else {
			switch c.kind {
			case stringColumn:
				field = c.text[i]
			case floatColumn:
				v := math.Float64frombits(c.words[i])
				if math.IsNaN(v) {
					field = "bits:" + strconv.FormatUint(c.words[i], 16)
				} else {
					field = strconv.FormatFloat(v, 'g', -1, 64)
				}
			case boolColumn:
				field = strconv.FormatBool(c.words[i] != 0)
			default:
				field = strconv.FormatInt(int64(c.words[i]), 10)
			}
		}
		// Always quote the field so an empty string is kept as a CSV record.
		if _, err := w.WriteString(`"` + strings.ReplaceAll(field, `"`, `""`) + "\"\n"); err != nil {
			return err
		}
	}
	return nil
}
