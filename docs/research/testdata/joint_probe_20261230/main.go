// Command main runs an offline, fixed-boundary probe of QVC layouts and
// outer-frame Zstd. It is a research artifact, not a storage implementation.
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdb/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdb/qvp"
)

type Series struct {
	SID   uint32
	TS    []int64
	Words []uint64
}

type Run struct {
	SID   uint32
	TS    []int64
	Words []uint64
}

type Group struct {
	Runs []Run
	Raw  []byte
}

type Frame struct {
	GroupIDs []int
	Rows     int
	Raw      []byte
}

type variant struct {
	Name string
	Opt  columncodec.Options
}

var variants = []variant{
	{"production", columncodec.Options{Strategy: columncodec.RepairFrameTicks}},
	{"auto", columncodec.Options{Strategy: columncodec.Auto}},
	{"raw", columncodec.Options{Strategy: columncodec.Raw}},
	{"planes", columncodec.Options{Strategy: columncodec.BytePlanes}},
	{"xor-row", columncodec.Options{Strategy: columncodec.XORRowFallback}},
	{"xor-widths", columncodec.Options{Strategy: columncodec.XORWidthFallback}},
}

type FrameResult struct {
	Index         int    `json:"i"`
	Rows          int    `json:"rows"`
	Groups        int    `json:"groups"`
	Raw           []int  `json:"raw"`
	DefaultComp   []int  `json:"default_comp"`
	FastComp      []int  `json:"fast_comp"`
	Valid         []bool `json:"valid"`
	DefaultStored []int  `json:"default_stored"`
	FastStored    []int  `json:"fast_stored"`
}

type CandidateTiming struct {
	Name         string `json:"name"`
	DefaultNanos int64  `json:"default_nanos"`
	FastNanos    int64  `json:"fast_nanos"`
}

type DictResult struct {
	Requested    int    `json:"requested_bytes"`
	History      string `json:"history"`
	ActualDict   int    `json:"actual_dictionary_bytes"`
	TrainFrames  int    `json:"train_frames"`
	TestFrames   int    `json:"test_frames"`
	TestRaw      int64  `json:"test_raw"`
	BaseStored   int64  `json:"baseline_stored"`
	DictStored   int64  `json:"dict_stored"`
	NetAfterDict int64  `json:"net_saving"`
	NetPPM       int64  `json:"net_ratio_million"`
	EncodeError  string `json:"encode_error,omitempty"`
	DecodeError  string `json:"decode_error,omitempty"`
	DecodeFrames int    `json:"decode_checked_frames"`
}

type StripResult struct {
	Kind              string `json:"kind"`
	Cap               int    `json:"cap_raw"`
	Chunks            int    `json:"chunks"`
	Strips            int    `json:"strips"`
	Raw               int64  `json:"raw"`
	IndependentStored int64  `json:"independent_stored"`
	WholeStored       int64  `json:"whole_stored"`
	SplitStored       int64  `json:"split_stored"`
}

type DecodeBench struct {
	Rounds         int   `json:"rounds"`
	Frames         int   `json:"frames"`
	BaseWireBytes  int64 `json:"base_wire_bytes"`
	AltWireBytes   int64 `json:"alt_wire_bytes"`
	BaseRestoreNs  int64 `json:"base_restore_ns"`
	AltRestoreNs   int64 `json:"alt_restore_ns"`
	BaseColumnsNs  int64 `json:"base_columns_ns"`
	AltColumnsNs   int64 `json:"alt_columns_ns"`
	VerifiedFrames int   `json:"verified_frame_decodes"`
}

type JoinResult struct {
	MaxRaw            int         `json:"max_requested_raw"`
	Chunks            int         `json:"chunks"`
	Independent       int64       `json:"independent_stored"`
	Joined            int64       `json:"joined_stored"`
	Raw               int64       `json:"raw"`
	Saved             int64       `json:"saved"`
	FrameHeadersSaved int64       `json:"frame_headers_saved"`
	Details           []JoinChunk `json:"details"`
}

type JoinChunk struct {
	FirstFrame        int   `json:"first_frame"`
	LastFrame         int   `json:"last_frame"`
	Raw               int64 `json:"raw"`
	Independent       int64 `json:"independent_stored"`
	Joined            int64 `json:"joined_stored"`
	FrameHeadersSaved int64 `json:"frame_headers_saved"`
}

type Report struct {
	Input          string            `json:"input"`
	Name           string            `json:"name"`
	Mode           string            `json:"mode"`
	SelectedRows   int               `json:"selected_rows"`
	Series         int               `json:"series"`
	Groups         int               `json:"groups"`
	Frames         int               `json:"frames"`
	Variants       []string          `json:"variants"`
	Validation     map[string]int    `json:"validation_rows"`
	GroupRows      int               `json:"group_rows"`
	FrameResults   []FrameResult     `json:"frame_results"`
	Dictionaries   []DictResult      `json:"dictionaries"`
	Joins          []JoinResult      `json:"joins"`
	Strips         []StripResult     `json:"strips"`
	Timings        []CandidateTiming `json:"timings"`
	SelectedGroups map[string]int    `json:"selected_groups"`
	Decode         *DecodeBench      `json:"decode_bench,omitempty"`
	ElapsedMillis  int64             `json:"elapsed_ms"`
}

func readPanel(path string, limit int) ([]Series, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var hdr [16]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, 0, err
	}
	if string(hdr[:4]) != "PAN1" {
		return nil, 0, errors.New("not PAN1")
	}
	n := int(binary.LittleEndian.Uint32(hdr[4:8]))
	fileRows := binary.LittleEndian.Uint64(hdr[8:16])
	series := make([]Series, n)
	for i := range series {
		var lb [2]byte
		if _, err := io.ReadFull(r, lb[:]); err != nil {
			return nil, 0, err
		}
		tagLen := int(binary.LittleEndian.Uint16(lb[:]))
		if _, err := r.Discard(tagLen); err != nil {
			return nil, 0, err
		}
		series[i].SID = uint32(i)
	}
	take := int(fileRows)
	if limit > 0 && limit < take {
		take = limit
	}
	var vars [20]byte
	selected := 0
	for row := 0; row < take; row++ {
		if _, err := io.ReadFull(r, vars[:]); err != nil {
			return nil, 0, err
		}
		ts := int64(binary.LittleEndian.Uint64(vars[0:8]))
		sid := binary.LittleEndian.Uint32(vars[8:12])
		if uint64(sid) >= uint64(len(series)) {
			return nil, 0, fmt.Errorf("PAN1 row %d has invalid sid %d", row, sid)
		}
		words := binary.LittleEndian.Uint64(vars[12:20])
		s := &series[sid]
		if len(s.TS) != 0 && ts <= s.TS[len(s.TS)-1] {
			return nil, 0, fmt.Errorf("PAN1 row %d is not strictly increasing within sid %d", row, sid)
		}
		s.TS = append(s.TS, ts)
		s.Words = append(s.Words, words)
		selected++
	}
	return series, selected, nil
}

func buildGroups(series []Series, groupRows int) ([]Group, error) {
	enc := qvp.NewGroup(columncodec.Float64, columncodec.Options{Strategy: columncodec.RepairFrameTicks})
	var current []Run
	var groups []Group
	closeGroup := func() error {
		if len(current) == 0 {
			return nil
		}
		var raw []byte
		off, n := enc.AppendTo(&raw)
		if off != 0 {
			return errors.New("new group buffer has non-zero offset")
		}
		groups = append(groups, Group{Runs: current, Raw: raw[:n]})
		current = nil
		return nil
	}
	for _, s := range series {
		for off := 0; off < len(s.TS); {
			if enc.Rows() >= groupRows || enc.RawLen() >= qvp.GroupTarget {
				if err := closeGroup(); err != nil {
					return nil, err
				}
			}
			n := min(groupRows-enc.Rows(), len(s.TS)-off)
			if n <= 0 {
				return nil, errors.New("non-positive run length before group close")
			}
			r := Run{SID: s.SID, TS: s.TS[off : off+n], Words: s.Words[off : off+n]}
			if err := enc.AddWords(r.SID, r.TS, r.Words); err != nil {
				return nil, fmt.Errorf("group sid %d at %d rows %d: %w", s.SID, off, n, err)
			}
			current = append(current, r)
			off += n
		}
	}
	if err := closeGroup(); err != nil {
		return nil, err
	}
	return groups, nil
}

func buildFrames(groups []Group, merged bool) []Frame {
	var frames []Frame
	var ids []int
	var buf []byte
	var rows int
	flush := func() {
		if len(ids) == 0 {
			return
		}
		frames = append(frames, Frame{GroupIDs: ids, Rows: rows, Raw: bytes.Clone(buf)})
		ids, buf, rows = nil, nil, 0
	}
	for i, group := range groups {
		target := qvp.FrameTarget
		if !merged && len(group.Runs) < 16 {
			target = 16 << 10
		}
		if len(buf) > 0 && len(buf)+len(group.Raw) > target {
			flush()
		}
		ids = append(ids, i)
		buf = append(buf, group.Raw...)
		rows += countRows(group)
	}
	flush()
	return frames
}

func countRows(g Group) int {
	n := 0
	for _, r := range g.Runs {
		n += len(r.TS)
	}
	return n
}

func encodeGroups(groups []Group, opt columncodec.Options) ([][]byte, error) {
	enc := qvp.NewGroup(columncodec.Float64, opt)
	out := make([][]byte, len(groups))
	for i, group := range groups {
		var buf []byte
		for _, r := range group.Runs {
			if err := enc.AddWords(r.SID, r.TS, r.Words); err != nil {
				return nil, fmt.Errorf("group %d sid %d: %w", i, r.SID, err)
			}
		}
		enc.AppendTo(&buf)
		if len(buf) > 0 {
			out[i] = buf
		}
	}
	return out, nil
}

func validateGroup(raw []byte, runs []Run) error {
	var got int
	var problem error
	s := new(qvp.Scratch)
	err := qvp.DecodeColumns(raw, false, 0, columncodec.Float64, func(sid uint32, ts []int64, col columncodec.Column) {
		if problem != nil {
			return
		}
		if got >= len(runs) {
			problem = fmt.Errorf("decoded extra run sid %d", sid)
			return
		}
		want := runs[got]
		if sid != want.SID || !slices.Equal(ts, want.TS) || len(col.Words) != len(want.Words) {
			problem = fmt.Errorf("run %d metadata mismatch got sid=%d rows=%d", got, sid, len(col.Words))
			return
		}
		for j := range col.Words {
			if col.Words[j] != want.Words[j] {
				problem = fmt.Errorf("run %d value %d bits %x != %x", got, j, col.Words[j], want.Words[j])
				return
			}
		}
		got++
	}, s)
	if err != nil {
		return err
	}
	if problem != nil {
		return problem
	}
	if got != len(runs) {
		return fmt.Errorf("decoded %d runs, expected %d", got, len(runs))
	}
	return nil
}

func newEncoder(level zstd.EncoderLevel, dict []byte) (*zstd.Encoder, error) {
	opts := []zstd.EOption{
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderLevel(level),
		zstd.WithWindowSize(1 << 20),
		zstd.WithLowerEncoderMem(true),
		zstd.WithZeroFrames(true),
	}
	if dict != nil {
		opts = append(opts, zstd.WithEncoderDict(dict))
	}
	return zstd.NewWriter(nil, opts...)
}

func selectedStored(raw, compressed int) int {
	if compressed < raw {
		return 13 + compressed
	}
	return 13 + raw
}

func joinBaseline(frames []Frame, enc *zstd.Encoder, maxRaw int) JoinResult {
	result := JoinResult{MaxRaw: maxRaw}
	var chunk []byte
	var frameCount int
	var independent int64
	var chunkIndependent int64
	var firstFrame int
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		compressed := enc.EncodeAll(chunk, nil)
		result.Chunks++
		result.Raw += int64(len(chunk))
		result.Joined += int64(selectedStored(len(chunk), len(compressed)))
		result.FrameHeadersSaved += int64(13 * max(0, frameCount-1))
		result.Details = append(result.Details, JoinChunk{
			FirstFrame: firstFrame, LastFrame: firstFrame + frameCount - 1, Raw: int64(len(chunk)),
			Independent: chunkIndependent, Joined: int64(selectedStored(len(chunk), len(compressed))),
			FrameHeadersSaved: int64(13 * max(0, frameCount-1)),
		})
		firstFrame += frameCount
		chunk, frameCount = chunk[:0], 0
		chunkIndependent = 0
		return nil
	}
	for _, f := range frames {
		if len(chunk) > 0 && len(chunk)+len(f.Raw) > maxRaw {
			if err := flush(); err != nil {
				panic(err)
			}
		}
		out := enc.EncodeAll(f.Raw, nil)
		one := int64(selectedStored(len(f.Raw), len(out)))
		independent += one
		chunkIndependent += one
		chunk = append(chunk, f.Raw...)
		frameCount++
	}
	if err := flush(); err != nil {
		panic(err)
	}
	result.Independent = independent
	result.Saved = independent - result.Joined
	return result
}

func splitGroup(raw []byte) (meta, times, values []byte, err error) {
	pos := 0
	_, n := binary.Varint(raw)
	if n <= 0 {
		return nil, nil, nil, errors.New("bad base varint")
	}
	pos += n
	var header [5]uint64
	for i := range header {
		value, nn := binary.Uvarint(raw[pos:])
		if nn <= 0 {
			return nil, nil, nil, errors.New("bad group header varint")
		}
		header[i] = value
		pos += nn
	}
	table, vectors, vals := header[2], header[3], header[4]
	if table > uint64(len(raw)-pos) {
		return nil, nil, nil, errors.New("group table too large")
	}
	pos += int(table)
	if vectors > uint64(len(raw)-pos) {
		return nil, nil, nil, errors.New("group time vectors too large")
	}
	startVectors := pos
	pos += int(vectors)
	if vals != uint64(len(raw)-pos) {
		return nil, nil, nil, errors.New("group value length mismatch")
	}
	return raw[:startVectors], raw[startVectors:pos], raw[pos:], nil
}

func stripProbe(groups []Group, frames []Frame, enc *zstd.Encoder, capRaw int) (StripResult, error) {
	result := StripResult{Cap: capRaw}
	var chunks [][]int
	if capRaw == 0 {
		result.Kind = "per_frame"
		for i := range frames {
			chunks = append(chunks, []int{i})
		}
	} else {
		result.Kind = "grouped_frames"
		var chunk []int
		var raw int
		flush := func() {
			if len(chunk) == 0 {
				return
			}
			chunks = append(chunks, chunk)
			chunk, raw = nil, 0
		}
		for i, f := range frames {
			if len(chunk) > 0 && raw+len(f.Raw) > capRaw {
				flush()
			}
			chunk = append(chunk, i)
			raw += len(f.Raw)
		}
		flush()
	}
	result.Chunks = len(chunks)
	for _, chunk := range chunks {
		var meta, times, values, whole []byte
		for _, fi := range chunk {
			whole = append(whole, frames[fi].Raw...)
			for _, gi := range frames[fi].GroupIDs {
				m, t, v, err := splitGroup(groups[gi].Raw)
				if err != nil {
					return result, fmt.Errorf("frame %d group %d: %w", fi, gi, err)
				}
				meta = append(meta, m...)
				times = append(times, t...)
				values = append(values, v...)
			}
		}
		for _, fi := range chunk {
			raw := frames[fi].Raw
			comp := enc.EncodeAll(raw, nil)
			result.IndependentStored += int64(selectedStored(len(raw), len(comp)))
		}
		wholeComp := enc.EncodeAll(whole, nil)
		result.WholeStored += int64(selectedStored(len(whole), len(wholeComp)))
		result.Raw += int64(len(meta) + len(times) + len(values))
		for _, stream := range [][]byte{meta, times, values} {
			if len(stream) == 0 {
				continue
			}
			comp := enc.EncodeAll(stream, nil)
			result.SplitStored += int64(selectedStored(len(stream), len(comp)))
			result.Strips++
		}
	}
	return result, nil
}

func encodeWireFrame(raw []byte, enc *zstd.Encoder) []byte {
	comp := enc.EncodeAll(raw, nil)
	payload, codec := comp, byte(qvp.ZstdFrame)
	if len(comp) >= len(raw) {
		payload, codec = raw, qvp.PlainFrame
	}
	header := qvp.FrameHeader(raw, payload, codec)
	wire := make([]byte, 0, qvp.FrameHeaderSize+len(payload))
	wire = append(wire, header[:]...)
	wire = append(wire, payload...)
	return wire
}

func decodeFrameColumns(raw []byte, scratch *qvp.Scratch) (int, error) {
	rows, off := 0, 0
	for off < len(raw) {
		n, err := encodedGroupSize(raw[off:])
		if err != nil {
			return rows, err
		}
		err = qvp.DecodeColumns(raw[off:off+n], false, 0, columncodec.Float64, func(_ uint32, ts []int64, col columncodec.Column) {
			if len(ts) != len(col.Words) {
				panic("column rows mismatch")
			}
			rows += len(ts)
		}, scratch)
		if err != nil {
			return rows, err
		}
		off += n
	}
	return rows, nil
}

func encodedGroupSize(raw []byte) (int, error) {
	pos := 0
	_, n := binary.Varint(raw)
	if n <= 0 {
		return 0, errors.New("bad base varint")
	}
	pos += n
	var header [5]uint64
	for i := range header {
		value, nn := binary.Uvarint(raw[pos:])
		if nn <= 0 {
			return 0, errors.New("bad group header varint")
		}
		header[i] = value
		pos += nn
	}
	size := uint64(pos) + header[2] + header[3] + header[4]
	if size > uint64(len(raw)) {
		return 0, errors.New("group exceeds frame")
	}
	return int(size), nil
}

func decodeBench(frames []Frame, altRaw [][]byte) *DecodeBench {
	enc, err := newEncoder(zstd.SpeedDefault, nil)
	if err != nil {
		panic(err)
	}
	defer enc.Close()
	result := &DecodeBench{Rounds: 5, Frames: len(frames)}
	var wires, expected [2][][]byte
	for fi, f := range frames {
		baseWire := encodeWireFrame(f.Raw, enc)
		chosen := f.Raw
		chosenWire := baseWire
		if altRaw[fi] != nil {
			altWire := encodeWireFrame(altRaw[fi], enc)
			if len(altWire) < len(baseWire) {
				chosen = altRaw[fi]
				chosenWire = altWire
			}
		}
		wires[1] = append(wires[1], chosenWire)
		wires[0] = append(wires[0], baseWire)
		expected[0] = append(expected[0], f.Raw)
		expected[1] = append(expected[1], chosen)
		result.BaseWireBytes += int64(len(baseWire))
		result.AltWireBytes += int64(len(wires[1][fi]))
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(1<<20))
	if err != nil {
		panic(err)
	}
	defer dec.Close()
	var scratch []byte
	var columns qvp.Scratch
	for fi := range frames {
		for p := 0; p < 2; p++ {
			if _, err := qvp.DecodeFrame(wires[p][fi], scratch, dec); err != nil {
				panic(err)
			}
		}
	}
	for round := 0; round < result.Rounds; round++ {
		order := [2]int{0, 1}
		if round%2 == 1 {
			order[0], order[1] = 1, 0
		}
		for _, p := range order {
			for fi := range frames {
				t0 := time.Now()
				raw, err := qvp.DecodeFrame(wires[p][fi], scratch, dec)
				if err != nil {
					panic(err)
				}
				elapsed := time.Since(t0).Nanoseconds()
				if p == 0 {
					result.BaseRestoreNs += elapsed
				} else {
					result.AltRestoreNs += elapsed
				}
				if !bytes.Equal(raw, expected[p][fi]) {
					panic("decoded frame differs from expected body")
				}
				result.VerifiedFrames++
				scratch = raw[:0]
				t0 = time.Now()
				n, err := decodeFrameColumns(raw, &columns)
				if err != nil {
					panic(err)
				}
				elapsed = time.Since(t0).Nanoseconds()
				if p == 0 {
					result.BaseColumnsNs += elapsed
				} else {
					result.AltColumnsNs += elapsed
				}
				if n != frames[fi].Rows {
					panic("decoded column row count differs from frame")
				}
			}
		}
	}
	return result
}

func tailHistory(frames [][]byte, n int) []byte {
	out := make([]byte, n)
	pos := n
	for i := len(frames) - 1; i >= 0 && pos > 0; i-- {
		f := frames[i]
		take := min(len(f), pos)
		pos -= take
		copy(out[pos:], f[len(f)-take:])
	}
	return out[pos:]
}

func spreadHistory(frames [][]byte, n int) []byte {
	out := make([]byte, 0, n)
	k := min(len(frames), 128)
	if k == 0 {
		return out
	}
	for j := 0; j < k && len(out) < n; j++ {
		idx := j * (len(frames) - 1) / max(1, k-1)
		f := frames[idx]
		quota := (n + k - 1) / k
		if room := n - len(out); quota > room {
			quota = room
		}
		if quota > len(f) {
			quota = len(f)
		}
		start := (len(f) - quota) / 2
		out = append(out, f[start:start+quota]...)
	}
	return out
}

func dictionaryProbe(train, test []Frame, baseStored []int, level zstd.EncoderLevel) []DictResult {
	if len(train) < 2 || len(test) == 0 {
		return nil
	}
	trainBodies := make([][]byte, len(train))
	for i := range train {
		trainBodies[i] = train[i].Raw
	}
	var results []DictResult
	for _, spec := range []struct {
		name string
		hist func([][]byte, int) []byte
	}{{"tail", tailHistory}, {"spread", spreadHistory}} {
		for _, size := range []int{8 << 10, 16 << 10, 32 << 10} {
			result := DictResult{Requested: size, History: spec.name, TrainFrames: len(train), TestFrames: len(test)}
			history := spec.hist(trainBodies, size)
			dict, err := zstd.BuildDict(zstd.BuildDictOptions{
				ID: 1, Contents: trainBodies, History: history, Level: level,
			})
			if err != nil {
				result.EncodeError = "build: " + err.Error()
				results = append(results, result)
				continue
			}
			result.ActualDict = len(dict)
			enc, err := newEncoder(level, dict)
			if err != nil {
				result.EncodeError = err.Error()
				results = append(results, result)
				continue
			}
			dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(1<<20), zstd.WithDecoderDicts(dict))
			if err != nil {
				result.DecodeError = err.Error()
			}
			for i, f := range test {
				result.TestRaw += int64(len(f.Raw))
				without := baseStored[i]
				result.BaseStored += int64(without)
				compressed := enc.EncodeAll(f.Raw, nil)
				with := selectedStored(len(f.Raw), len(compressed))
				result.DictStored += int64(with)
				if len(compressed) < len(f.Raw) && dec != nil && result.DecodeError == "" {
					got, err := dec.DecodeAll(compressed, nil)
					if err != nil {
						result.DecodeError = err.Error()
					} else if !bytes.Equal(got, f.Raw) {
						result.DecodeError = "dictionary decodes to different frame bytes"
					} else {
						result.DecodeFrames++
					}
				}
			}
			if result.EncodeError == "" {
				result.NetAfterDict = result.BaseStored - result.DictStored - int64(result.ActualDict)
				result.NetPPM = result.NetAfterDict * 1_000_000 / max64(1, result.BaseStored)
			}
			enc.Close()
			if dec != nil {
				dec.Close()
			}
			results = append(results, result)
		}
	}
	return results
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func main() {
	input := flag.String("in", "", "PAN1 input")
	name := flag.String("name", "", "corpus name for output")
	mode := flag.String("mode", "flush", "flush or merge")
	limit := flag.Int("limit", 0, "maximum input rows; 0 means all")
	out := flag.String("out", "", "JSON output path")
	bench := flag.Bool("bench", false, "also measure cold frame restore and full-column decode CPU")
	flag.Parse()
	if *input == "" || *out == "" || (*mode != "flush" && *mode != "merge") {
		flag.Usage()
		os.Exit(2)
	}
	start := time.Now()
	series, selected, err := readPanel(*input, *limit)
	if err != nil {
		panic(err)
	}
	groupRows := qvp.FlushGroupRows
	merged := *mode == "merge"
	if merged {
		groupRows = qvp.MergeGroupRows
	}
	fmt.Fprintf(os.Stderr, "%s %s: %d rows, %d series; building groups\n", *name, *mode, selected, len(series))
	groups, err := buildGroups(series, groupRows)
	if err != nil {
		panic(err)
	}
	frames := buildFrames(groups, merged)
	nonempty := 0
	for i := range series {
		if len(series[i].TS) > 0 {
			nonempty++
		}
	}
	report := Report{
		Input: filepath.ToSlash(*input), Name: *name, Mode: *mode, SelectedRows: selected,
		Series: nonempty, Groups: len(groups), Frames: len(frames), GroupRows: groupRows,
		Validation: make(map[string]int),
	}
	type hybridSpec struct {
		name          string
		alt           int
		allowExtraPPM int64
	}
	// These select an alternative only when it costs no more first-stage bytes
	// for that individual group. The complete frame is then compared against
	// production at the same Zstd level. No per-frame oracle choice is assumed.
	hybrids := []hybridSpec{
		{"prod-or-planes", 3, 0},
		{"prod-or-xor-row", 4, 0},
		{"prod-or-xor-widths", 5, 0},
		{"prod-or-planes-05pct", 3, 5_000},
		{"prod-or-planes-1pct", 3, 10_000},
		{"prod-or-planes-2pct", 3, 20_000},
		{"prod-or-planes-5pct", 3, 50_000},
		{"prod-or-planes-10pct", 3, 100_000},
		{"prod-or-planes-20pct", 3, 200_000},
	}
	totalVariants := len(variants) + len(hybrids)
	for _, v := range variants {
		report.Variants = append(report.Variants, v.Name)
	}
	for _, h := range hybrids {
		report.Variants = append(report.Variants, h.name)
	}
	report.Timings = make([]CandidateTiming, totalVariants)
	report.SelectedGroups = make(map[string]int)
	for i, name := range report.Variants {
		report.Timings[i].Name = name
	}
	results := make([]FrameResult, len(frames))
	for i, f := range frames {
		results[i].Index = i
		results[i].Rows = f.Rows
		results[i].Groups = len(f.GroupIDs)
		n := totalVariants
		results[i].Raw = make([]int, n)
		results[i].DefaultComp = make([]int, n)
		results[i].FastComp = make([]int, n)
		results[i].DefaultStored = make([]int, n)
		results[i].FastStored = make([]int, n)
		results[i].Valid = make([]bool, n)
		for j := range n {
			results[i].Raw[j] = -1
			results[i].DefaultComp[j] = -1
			results[i].FastComp[j] = -1
		}
	}
	defEnc, err := newEncoder(zstd.SpeedDefault, nil)
	if err != nil {
		panic(err)
	}
	defer defEnc.Close()
	fastEnc, err := newEncoder(zstd.SpeedFastest, nil)
	if err != nil {
		panic(err)
	}
	defer fastEnc.Close()
	baseGroups := make([][]byte, len(groups))
	for i, group := range groups {
		if err := validateGroup(group.Raw, group.Runs); err != nil {
			panic(fmt.Errorf("production group %d: %w", i, err))
		}
		baseGroups[i] = group.Raw
		report.Validation["production"] += countRows(group)
	}
	baselineStored := make([]int, len(frames))
	hybridP10 := make([][]byte, len(frames))
	for ci, v := range variants {
		fmt.Fprintf(os.Stderr, "%s %s: %s\n", *name, *mode, v.Name)
		var defaultNanos, fastNanos int64
		var encoded [][]byte
		if ci == 0 {
			encoded = baseGroups
		} else {
			encoded, err = encodeGroups(groups, v.Opt)
			if err != nil {
				panic(fmt.Errorf("%s: %w", v.Name, err))
			}
			for gi, raw := range encoded {
				if err := validateGroup(raw, groups[gi].Runs); err != nil {
					panic(fmt.Errorf("%s group %d: %w", v.Name, gi, err))
				}
				report.Validation[v.Name] += countRows(groups[gi])
			}
		}
		for fi, f := range frames {
			size := 0
			for _, gi := range f.GroupIDs {
				size += len(encoded[gi])
			}
			results[fi].Raw[ci] = size
			if size > qvp.FrameLimit {
				continue
			}
			var raw []byte
			if len(f.GroupIDs) == 1 {
				raw = encoded[f.GroupIDs[0]]
			} else {
				raw = make([]byte, 0, size)
				for _, gi := range f.GroupIDs {
					raw = append(raw, encoded[gi]...)
				}
			}
			results[fi].Valid[ci] = true
			t0 := time.Now()
			comp := defEnc.EncodeAll(raw, nil)
			elapsed := time.Since(t0).Nanoseconds()
			defaultNanos += elapsed
			results[fi].DefaultComp[ci] = len(comp)
			results[fi].DefaultStored[ci] = selectedStored(len(raw), len(comp))
			t0 = time.Now()
			comp = fastEnc.EncodeAll(raw, nil)
			elapsed = time.Since(t0).Nanoseconds()
			fastNanos += elapsed
			results[fi].FastComp[ci] = len(comp)
			results[fi].FastStored[ci] = selectedStored(len(raw), len(comp))
			if ci == 0 {
				baselineStored[fi] = results[fi].DefaultStored[ci]
			}
		}
		report.Timings[ci].DefaultNanos = defaultNanos
		report.Timings[ci].FastNanos = fastNanos
		for hi, h := range hybrids {
			if h.alt != ci {
				continue
			}
			hci := len(variants) + hi
			selectedGroups := 0
			for gi := range groups {
				limit := int64(len(baseGroups[gi])) + int64(len(baseGroups[gi]))*h.allowExtraPPM/1_000_000
				if int64(len(encoded[gi])) <= limit {
					selectedGroups++
				}
			}
			var defaultNanos, fastNanos int64
			for fi, f := range frames {
				size := 0
				for _, gi := range f.GroupIDs {
					limit := int64(len(baseGroups[gi])) + int64(len(baseGroups[gi]))*h.allowExtraPPM/1_000_000
					if int64(len(encoded[gi])) <= limit {
						size += len(encoded[gi])
					} else {
						size += len(baseGroups[gi])
					}
				}
				results[fi].Raw[hci] = size
				if size > qvp.FrameLimit {
					continue
				}
				raw := make([]byte, 0, size)
				for _, gi := range f.GroupIDs {
					limit := int64(len(baseGroups[gi])) + int64(len(baseGroups[gi]))*h.allowExtraPPM/1_000_000
					if int64(len(encoded[gi])) <= limit {
						raw = append(raw, encoded[gi]...)
					} else {
						raw = append(raw, baseGroups[gi]...)
					}
				}
				results[fi].Valid[hci] = true
				if h.name == "prod-or-planes-10pct" {
					hybridP10[fi] = raw
				}
				t0 := time.Now()
				comp := defEnc.EncodeAll(raw, nil)
				elapsed := time.Since(t0).Nanoseconds()
				defaultNanos += elapsed
				results[fi].DefaultComp[hci] = len(comp)
				results[fi].DefaultStored[hci] = selectedStored(len(raw), len(comp))
				t0 = time.Now()
				comp = fastEnc.EncodeAll(raw, nil)
				elapsed = time.Since(t0).Nanoseconds()
				fastNanos += elapsed
				results[fi].FastComp[hci] = len(comp)
				results[fi].FastStored[hci] = selectedStored(len(raw), len(comp))
			}
			report.Timings[hci].DefaultNanos = defaultNanos
			report.Timings[hci].FastNanos = fastNanos
			report.SelectedGroups[h.name] = selectedGroups
			fmt.Fprintf(os.Stderr, "%s %s: %s (selected groups=%d)\n", *name, *mode, h.name, selectedGroups)
		}
	}
	report.FrameResults = results
	report.Joins = append(report.Joins, joinBaseline(frames, defEnc, 1<<20))
	for _, capRaw := range []int{0, 16 << 10, 64 << 10, 256 << 10, 1 << 20} {
		strip, err := stripProbe(groups, frames, defEnc, capRaw)
		if err != nil {
			panic(err)
		}
		report.Strips = append(report.Strips, strip)
	}
	if len(frames) >= 5 {
		trainEnd := max(1, len(frames)*60/100)
		report.Dictionaries = dictionaryProbe(frames[:trainEnd], frames[trainEnd:], baselineStored[trainEnd:], zstd.SpeedDefault)
	}
	if *bench {
		report.Decode = decodeBench(frames, hybridP10)
	}
	report.ElapsedMillis = time.Since(start).Milliseconds()
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		panic(err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		panic(err)
	}
	fmt.Fprintf(os.Stderr, "wrote %s (%d frames, %d ms)\n", *out, len(frames), report.ElapsedMillis)
}
