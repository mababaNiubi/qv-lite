package tsdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/mababaNiubi/variant"
)

var scratchTypes = map[string]ColumnType{
	"float": ColumnTypeFloat, "int": ColumnTypeInt, "bool": ColumnTypeBool,
	"string": ColumnTypeString, "map": ColumnTypeStructure,
}

// One configuration per process, using the same production write matrix for
// acceptance, WAL visibility, segment completion, latency and live heap.
func TestTimeScratchValueMatrix(t *testing.T) {
	if os.Getenv("QV_SCRATCH_MATRIX") != "1" {
		t.Skip("opt-in timestamp scratch comparison")
	}
	kind := os.Getenv("QV_SCRATCH_KIND")
	typ, ok := scratchTypes[kind]
	if !ok {
		t.Fatalf("unknown payload %q", kind)
	}
	tags := matrixEnvInt(t, "QV_SCRATCH_TAGS", 10000)
	points := matrixEnvInt(t, "QV_MATRIX_POINTS", 800000)
	rounds := matrixEnvInt(t, "QV_MATRIX_ROUNDS", 2)
	layout := os.Getenv("QV_SCRATCH_LAYOUT")
	if points%tags != 0 || (layout != "cyclic" && layout != "burst8") || (layout == "burst8" && points%(8*tags) != 0) {
		t.Fatalf("incomplete tag sweep: tags=%d points=%d layout=%q", tags, points, layout)
	}
	cadence := os.Getenv("QV_SCRATCH_CADENCE")
	if cadence != "regular" && cadence != "jitter" {
		t.Fatalf("unknown cadence %q", cadence)
	}
	runWriteMatrixScenario(t, matrixScenario{
		name: fmt.Sprintf("%s/%d/%s/%s", kind, tags, cadence, layout), tags: tags,
		writers: 1, batch: 256, valueType: typ, jitter: cadence == "jitter", scratchLayout: layout,
	}, points, rounds)
}

// Sample actual wire headers outside the final timed round. A string payload
// can fill a WAL before a cyclic writer revisits a tag. In that case a jitter
// workload may mostly produce singletons, which contain no packed deltas.
func scratchModeSample(t *testing.T, table *ssTable, first int) map[string]int {
	t.Helper()
	count := matrixLogicalBlocks(table) - first
	n := min(count, 256)
	modes := map[string]int{"singleton": 0, "rle": 0, "packed": 0, "raw": 0}
	pos, sample := 0, 0
	table.segments.Range(func(seg, _ FileSegment) bool {
		index := seg.GetIndex()
		if index == nil {
			return true
		}
		defer seg.CloseReader()
		for sample < n {
			block := first + sample*count/n - pos
			if block >= len(index.Blocks) {
				break
			}
			_, wire, _, err := seg.ReadAt(index.Blocks[block].Offset, &table.tableInfo)
			if err != nil || len(wire) == 0 {
				t.Fatalf("read sampled timestamp block: %v", err)
			}
			switch wire[0] >> 4 {
			case timeCompressedPackedSimple:
				if len(wire) == 9 {
					modes["singleton"]++
				} else {
					modes["packed"]++
				}
			case timeUncompressed:
				modes["raw"]++
			case timeCompressedRLE:
				modes["rle"]++
			default:
				t.Fatalf("unknown timestamp marker %x", wire[0])
			}
			sample++
		}
		pos += len(index.Blocks)
		return sample < n
	})
	if n == 0 || sample != n {
		t.Fatalf("sampled %d/%d blocks", sample, n)
	}
	return modes
}

// Cross-binary fixture. Each writer seals two generations and leaves a third
// generation's points in the WAL. The other binary reopens the database and
// verifies all five value types, plus stored timestamp bytes for every block.
func TestTimeScratchExchange(t *testing.T) {
	mode := os.Getenv("QV_SCRATCH_EXCHANGE")
	if mode == "" {
		t.Skip("opt-in cross-binary segment and WAL recovery")
	}
	if mode != "write" && mode != "read" {
		t.Fatal("invalid fixture mode")
	}
	dir := os.Getenv("QV_SCRATCH_DB")
	if dir == "" || os.Getenv("QV_SCRATCH_MANIFEST") == "" {
		t.Fatal("fixture and manifest paths required")
	}
	db, err := Open(Config{Path: dir, AsyncFlush: true, WalConfig: WalConfig{MaxFileSize: 128 << 20}}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	kinds := []string{"float", "int", "bool", "string", "map"}
	if mode == "write" {
		for _, kind := range kinds {
			attr := ColumnAttribute{Name: kind, Type: scratchTypes[kind], FloatPrecision: 2}
			if os.Getenv("QV_SCRATCH_SCHEMA") == "adaptive" {
				attr.Type = ColumnTypeUnknown
			} else if kind == "map" {
				attr.Structure = []ColumnAttribute{{Name: "value", Type: ColumnTypeFloat, FloatPrecision: 2}, {Name: "count", Type: ColumnTypeInt}, {Name: "ok", Type: ColumnTypeBool}}
			}
			if err := db.CreateTable(TableInfo{ColumnAttribute: attr}); err != nil {
				t.Fatal(err)
			}
		}
	}
	manifest := make(map[string]string)
	for _, kind := range kinds {
		table, ok := db.ssTables.Load(kind)
		if !ok {
			t.Fatalf("missing table %s", kind)
		}
		series := []string{"singleton", "regular", "raw", "window239", "window240", "window241", "window481", "large"}
		if mode == "write" {
			for cycle := 0; cycle < 3; cycle++ {
				for _, tag := range series {
					ts := scratchTimes(tag, cycle)
					points := make([]TagPoint, len(ts))
					for i, tm := range ts {
						points[i] = TagPoint{Tag: tag, Timestamp: tm, Value: scratchFixtureValue(kind, i+cycle)}
					}
					if n, err := db.WriteBatch(kind, points); n != len(points) || err != nil {
						t.Fatalf("fixture write %d/%d: %v", n, len(points), err)
					}
				}
				if err := table.batcher.Flush(); err != nil {
					t.Fatal(err)
				}
				if cycle < 2 {
					if err := matrixSealAndDrain(table); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, column := range table.tags.columns {
				if column.tmsCompressor == nil || (column.tmsCompressor.enc != nil) != (os.Getenv("QV_SCRATCH_VARIANT") == "baseline") {
					t.Fatal("unexpected per-column packed encoder ownership after flush")
				}
			}
		}
		names := make(map[tagCode]string)
		for _, tag := range series {
			code, ok := table.tags.Meta.Load(tag)
			if !ok {
				t.Fatalf("missing tag %s", tag)
			}
			names[code] = tag
			got, err := db.QueryAll(kind, tag, 0, 1<<62, nil)
			if err != nil {
				t.Fatal(err)
			}
			pos := 0
			for cycle := 0; cycle < 3; cycle++ {
				for i, tm := range scratchTimes(tag, cycle) {
					want := scratchFixtureValue(kind, i+cycle)
					if pos >= len(got) || got[pos].Tms != tm || !got[pos].V.IsEqual(want) || !want.IsEqual(got[pos].V) {
						t.Fatalf("%s/%s point %d did not round trip", kind, tag, pos)
					}
					pos++
				}
			}
			if pos != len(got) {
				t.Fatalf("%s/%s got %d points, want %d", kind, tag, len(got), pos)
			}
		}
		table.segments.Range(func(seg, _ FileSegment) bool {
			defer seg.CloseReader()
			for _, block := range seg.GetIndex().Blocks {
				_, wire, _, err := seg.ReadAt(block.Offset, &table.tableInfo)
				if err != nil || len(wire) == 0 {
					t.Fatalf("fixture block: %v", err)
				}
				tag := names[block.Attribute]
				ref := NewTimeEncoder(32)
				for cycle := 0; cycle < 2; cycle++ {
					for _, tm := range scratchTimes(tag, cycle) {
						if tm >= block.MinTime && tm <= block.MaxTime {
							ref.Write(tm)
						}
					}
				}
				gold, err := ref.Bytes()
				if err != nil || !bytes.Equal(wire, gold) {
					t.Fatalf("%s/%s block at %d differs from dedicated encoder: %v", kind, tag, block.MinTime, err)
				}
				key := fmt.Sprintf("%s/%s/%d", kind, tag, block.MinTime)
				if _, duplicate := manifest[key]; duplicate {
					t.Fatalf("duplicate block %s", key)
				}
				manifest[key] = fmt.Sprintf("%x", sha256.Sum256(wire))
			}
			return true
		})
	}
	if len(manifest) != len(kinds)*8*2 {
		t.Fatalf("unexpected number of persisted timestamp blocks: %d", len(manifest))
	}
	b, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("QV_SCRATCH_MANIFEST"), b, 0644); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s verified %d timestamp blocks plus WAL tails for all five types", mode, len(manifest))
}

func scratchTimes(tag string, cycle int) []int64 {
	if tag == "raw" {
		if cycle == 0 {
			return []int64{1, (1 << 60) + 17, (1 << 60) + 21}
		}
		return []int64{(1 << 60) + int64(cycle)*1000}
	}
	start := int64(1_650_000_000_000_000_000) + int64(cycle)*1_000_000_000
	counts := map[string]int{"singleton": 1, "regular": 80, "window239": 240, "window240": 241, "window241": 242, "window481": 482, "large": 33002}
	n := counts[tag]
	if cycle == 2 {
		n = 1
	}
	ts := make([]int64, n)
	for i := range ts {
		ts[i] = start
		start++
		// Long unit-delta prefixes exercise simple8b's streaming window.
		if tag != "regular" && i%239 == 0 {
			start += int64(i%7 + 1)
		}
	}
	return ts
}

func scratchFixtureValue(kind string, i int) variant.Variant {
	switch kind {
	case "int":
		return variant.NewInt64(int64(i%127) - 63)
	case "bool":
		return variant.NewBool(i%3 == 0)
	case "float":
		return variant.NewFloat64(float64(i%127) * 0.25)
	case "string":
		return variant.NewString(fmt.Sprintf("mode-%03d", i%73))
	case "map":
		return variant.New(map[string]variant.Variant{"value": scratchFixtureValue("float", i), "count": scratchFixtureValue("int", i), "ok": scratchFixtureValue("bool", i)})
	default:
		panic("invalid fixture type")
	}
}

// Different tables can flush simultaneously. A process-wide packed encoder
// would mix the tables' deltas or race here even with one writer per table.
func TestTimeScratchParallelTableFlush(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir(), AsyncFlush: true, WalConfig: WalConfig{MaxFileSize: 2 << 20}}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	names := []string{"first", "second", "third"}
	for _, name := range names {
		if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: name, Type: ColumnTypeInt}}); err != nil {
			t.Fatal(err)
		}
	}
	for tableIndex, name := range names {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			table, _ := db.ssTables.Load(name)
			const perRound = 4000
			timestamp := func(i int) int64 { return 1_650_000_000_000_000_000 + int64(i*1000+i%2*(tableIndex+3)) }
			for round := 0; round < 4; round++ {
				batch := make([]TagPoint, perRound)
				for i := range batch {
					seq := round*perRound + i
					batch[i] = TagPoint{Tag: "sensor", Timestamp: timestamp(seq), Value: variant.NewInt(seq)}
				}
				if n, err := db.WriteBatch(name, batch); n != perRound || err != nil {
					t.Fatalf("accepted %d: %v", n, err)
				}
				if err := table.batcher.Flush(); err != nil {
					t.Fatal(err)
				}
				if err := matrixSealAndDrain(table); err != nil {
					t.Fatal(err)
				}
			}
			points, err := db.QueryAll(name, "sensor", 0, 1<<62, nil)
			if err != nil || len(points) != 4*perRound {
				t.Fatalf("read %d points: %v", len(points), err)
			}
			for i, p := range points {
				if p.Tms != timestamp(i) || !p.V.IsEqual(variant.NewInt(i)) {
					t.Fatalf("point %d corrupted", i)
				}
			}
		})
	}
}
