// tscompressbench compares the current qv-lite column codecs with a standalone
// two-stage prototype using bitwise round trips and reproducible workloads.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

const defaultModes = "current-zstd,current-none,two-zstd,two-lz4,two-none,two-zstd-scan"

type result struct {
	Case          string         `json:"case"`
	Mode          string         `json:"mode"`
	Rows          int            `json:"rows"`
	RawBytes      int            `json:"raw_bytes"`
	Bytes         int            `json:"encoded_bytes"`
	BytesPerRow   float64        `json:"bytes_per_row"`
	RawRatio      float64        `json:"raw_to_encoded"`
	EncodeNS      float64        `json:"encode_ns_per_row"`
	DecodeNS      float64        `json:"decode_ns_per_row"`
	Changed       int            `json:"changed_rows"`
	EncodedSHA256 string         `json:"encoded_sha256,omitempty"`
	DecodedSHA256 string         `json:"decoded_sha256,omitempty"`
	ColumnCodecs  map[string]int `json:"column_codecs,omitempty"`
	PayloadCodecs map[string]int `json:"payload_codecs,omitempty"`
	Error         string         `json:"error,omitempty"`
}

type report struct {
	Go        string   `json:"go"`
	OS        string   `json:"os"`
	Arch      string   `json:"arch"`
	Procs     int      `json:"gomaxprocs"`
	BlockRows int      `json:"block_rows"`
	TileRows  int      `json:"tile_rows"`
	Seed      uint64   `json:"seed"`
	Precision int      `json:"current_float_precision"`
	Repeats   int      `json:"repeats"`
	MinTimeMS int64    `json:"min_time_ms"`
	Results   []result `json:"results"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "tscompressbench:", err)
		os.Exit(1)
	}
}

func run() error {
	rows := flag.Int("rows", 16384, "rows per column block")
	blocks := flag.Int("blocks", 3, "blocks per synthetic workload")
	tile := flag.Int("tile", 4096, "rows per stage-one tile")
	seed := flag.Uint64("seed", 42, "synthetic data seed")
	match := flag.String("case", ".", "regular expression selecting synthetic workloads")
	modes := flag.String("modes", defaultModes, "comma-separated codecs (see README.md for the full list)")
	duration := flag.Duration("time", 35*time.Millisecond, "minimum time per timing sample and operation")
	repeats := flag.Int("repeat", 3, "number of timing samples, reported as median")
	precision := flag.Int("precision", -1, "current float precision (-1 exact XDMI, 0 auto, 1–19 configured decimals)")
	path := flag.String("csv", "", "headerless, single-column CSV in series order, with \\N for NULL")
	kind := flag.String("type", "", "CSV type (ts, int, float, bool, string); ts is signed nanoseconds")
	jsonOutput := flag.Bool("json", false, "emit JSON instead of the table")
	export := flag.String("export", "", "write the selected synthetic fixtures and their manifest to a new ZIP file")
	flag.Parse()
	if flag.NArg() != 0 || (*export != "" && *path != "") || *rows < 1 || *rows > maxRows || *tile < 1 || *tile > maxRows ||
		*blocks < 1 || *blocks > 128 || *repeats < 1 || *duration <= 0 || *precision < -1 || *precision > 19 {
		return fmt.Errorf("invalid arguments (see -help)")
	}
	selected := strings.Split(*modes, ",")
	for i, name := range selected {
		selected[i] = strings.TrimSpace(name)
		switch selected[i] {
		case "current-none", "current-zstd", "current-lz4", "two-none", "two-zstd", "two-zstd-scan", "two-lz4", "two-zstd-fast", "two-zstd-best", "two-zstd-byte-ids", "two-zstd-entropy-gate", "two-zstd-time-scale", "two-zstd-decimal-tiles":
		default:
			return fmt.Errorf("unknown mode %q", name)
		}
	}
	var workloads []workload
	if *path == "" {
		filter, err := regexp.Compile(*match)
		if err != nil {
			return err
		}
		workloads = synthetic(*rows, *blocks, *seed, filter.MatchString)
		if len(workloads) == 0 {
			return fmt.Errorf("no synthetic workload matches %q", *match)
		}
	} else {
		w, err := readCSV(*path, *kind, *rows)
		if err != nil {
			return err
		}
		workloads = []workload{w}
	}
	if *export != "" {
		return exportWorkloads(*export, workloads, *rows, *blocks, *seed)
	}
	r := report{Go: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH,
		Procs: runtime.GOMAXPROCS(0), BlockRows: *rows, TileRows: *tile, Seed: *seed,
		Precision: *precision, Repeats: *repeats, MinTimeMS: duration.Milliseconds()}
	for _, w := range workloads {
		for _, name := range selected {
			row, err := benchmark(w, name, *tile, *precision, *repeats, *duration)
			if err != nil {
				return fmt.Errorf("%s/%s: %w", w.name, name, err)
			}
			r.Results = append(r.Results, row)
		}
	}
	if *jsonOutput {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(r)
	}
	return printTable(r)
}

func printTable(r report) error {
	fmt.Printf("%s %s/%s  GOMAXPROCS=%d  block=%d  tile=%d  seed=%d  float precision=%d\n",
		r.Go, r.OS, r.Arch, r.Procs, r.BlockRows, r.TileRows, r.Seed, r.Precision)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "CASE\tMODE\tBYTES\tB/ROW\tRAW/ENC\tENC NS/ROW\tDEC NS/ROW\tCHANGED\tROUTE")
	for _, row := range r.Results {
		if row.Error != "" {
			fmt.Fprintf(w, "%s\t%s\t-\t-\t-\t-\t-\t-\t%s\n", row.Case, row.Mode, row.Error)
			continue
		}
		var parts []string
		for _, group := range []map[string]int{row.ColumnCodecs, row.PayloadCodecs} {
			for name, count := range group {
				parts = append(parts, fmt.Sprintf("%s:%d", name, count))
			}
		}
		slices.Sort(parts)
		fmt.Fprintf(w, "%s\t%s\t%d\t%.3f\t%.2fx\t%.2f\t%.2f\t%d\t%s\n", row.Case, row.Mode,
			row.Bytes, row.BytesPerRow, row.RawRatio, row.EncodeNS, row.DecodeNS, row.Changed, strings.Join(parts, ","))
	}
	return w.Flush()
}

func benchmark(w workload, name string, tileRows, precision, repeats int, duration time.Duration) (result, error) {
	r := result{Case: w.name, Mode: name}
	var encode func(fixture) ([]byte, error)
	var decode func([]byte, fixture) (column, error)
	current := strings.HasPrefix(name, "current-")
	if current {
		b := newBaseline(w.blocks[0].kind, strings.TrimPrefix(name, "current-"), w.blocks[0].rows(), precision)
		encode, decode = b.encode, b.decode
	} else {
		stage, level := zstdFrame, zstd.SpeedDefault
		switch name {
		case "two-none":
			stage = plain
		case "two-lz4":
			stage = lz4Block
		case "two-zstd-fast":
			level = zstd.SpeedFastest
		case "two-zstd-best":
			level = zstd.SpeedBestCompression
		}
		e, err := newTwoStage(tileRows, name == "two-zstd-scan", stage, level)
		if err != nil {
			return r, err
		}
		defer e.close()
		e.byteIDs = name == "two-zstd-byte-ids"
		e.entropyGate = name == "two-zstd-entropy-gate"
		e.timeScale = name == "two-zstd-time-scale"
		e.decimalTiles = name == "two-zstd-decimal-tiles"
		r.ColumnCodecs, r.PayloadCodecs = make(map[string]int), make(map[string]int)
		encode = func(f fixture) ([]byte, error) { return e.encode(f.column) }
		decode = func(block []byte, _ fixture) (column, error) { return e.decode(block) }
	}
	encoded := make([][]byte, len(w.blocks))
	encodedHash, decodedHash := sha256.New(), sha256.New()
	for i, f := range w.blocks {
		data, err := encode(f)
		if err != nil {
			if current && (errors.Is(err, tsdb.ErrorUnsupportedNaN) || errors.Is(err, tsdb.ErrorUnsupportedInf)) {
				r.Error = err.Error()
				return r, nil
			}
			return r, err
		}
		encoded[i] = bytes.Clone(data)
		hashSizedBytes(encodedHash, data)
		got, err := decode(encoded[i], f)
		if err != nil {
			return r, err
		}
		changed, err := compare(f.column, got, current && precision >= 0 && f.kind == floatColumn)
		if err != nil {
			return r, fmt.Errorf("block %d: %w", i, err)
		}
		hashColumn(decodedHash, got)
		r.Changed += changed
		r.Bytes += len(data)
		r.Rows += f.rows()
		r.RawBytes += rawSize(f.column)
		if !current {
			label := stageOne(data[8]).String()
			if data[28] != noScale {
				label = fmt.Sprintf("decimal%v+%s", data[28], label)
			}
			r.ColumnCodecs[label]++
			r.PayloadCodecs[stageTwo(data[9]).String()]++
		}
	}
	r.EncodedSHA256 = fmt.Sprintf("%x", encodedHash.Sum(nil))
	r.DecodedSHA256 = fmt.Sprintf("%x", decodedHash.Sum(nil))
	var err error
	r.BytesPerRow = float64(r.Bytes) / float64(r.Rows)
	r.RawRatio = float64(r.RawBytes) / float64(r.Bytes)
	r.EncodeNS, err = measure(repeats, duration, r.Rows, func() error {
		for _, f := range w.blocks {
			if _, err := encode(f); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return r, err
	}
	r.DecodeNS, err = measure(repeats, duration, r.Rows, func() error {
		for i, f := range w.blocks {
			if _, err := decode(encoded[i], f); err != nil {
				return err
			}
		}
		return nil
	})
	return r, err
}

func hashSizedBytes(h hash.Hash, b []byte) {
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(b)))
	h.Write(length[:])
	h.Write(b)
}

func hashColumn(h hash.Hash, c column) {
	var word [9]byte
	word[0] = byte(c.kind)
	binary.LittleEndian.PutUint64(word[1:], uint64(c.rows()))
	h.Write(word[:])
	for i := 0; i < c.rows(); i++ {
		if !c.isValid(i) {
			word[0] = 0
			h.Write(word[:1])
			continue
		}
		word[0] = 1
		if c.kind == stringColumn {
			h.Write(word[:1])
			hashSizedBytes(h, []byte(c.text[i]))
			continue
		}
		binary.LittleEndian.PutUint64(word[1:], c.words[i])
		h.Write(word[:])
	}
}

func compare(want, got column, allowFloatChanges bool) (int, error) {
	if got.kind != want.kind || got.rows() != want.rows() {
		return 0, fmt.Errorf("decoded type or row count differs")
	}
	changed := 0
	for i := 0; i < want.rows(); i++ {
		if got.isValid(i) != want.isValid(i) {
			return 0, fmt.Errorf("row %d: NULL flag differs", i)
		}
		if !want.isValid(i) {
			continue
		}
		if want.kind == stringColumn {
			if got.text[i] != want.text[i] {
				return 0, fmt.Errorf("row %d: string differs", i)
			}
		} else if want.words[i] != got.words[i] {
			changed++
			if !allowFloatChanges {
				return 0, fmt.Errorf("row %d: got %#x, expected %#x", i, got.words[i], want.words[i])
			}
		}
	}
	return changed, nil
}

func rawSize(c column) int {
	n := len(c.valid)
	switch c.kind {
	case boolColumn:
		return n + c.rows()
	case stringColumn:
		for i, s := range c.text {
			if c.isValid(i) {
				n += len(s)
			}
		}
		return n + 4*c.rows() // per-row length
	default:
		return n + 8*c.rows()
	}
}

func measure(repeats int, minimum time.Duration, rows int, op func() error) (float64, error) {
	samples := make([]float64, repeats)
	for i := range samples {
		var elapsed time.Duration
		iterations := 0
		start := time.Now()
		for elapsed < minimum {
			if err := op(); err != nil {
				return 0, err
			}
			iterations++
			elapsed = time.Since(start)
		}
		samples[i] = float64(elapsed) / (float64(iterations) * float64(rows))
	}
	slices.Sort(samples)
	return (samples[(len(samples)-1)/2] + samples[len(samples)/2]) / 2, nil
}
