package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

type valuePacketStage byte

const (
	stageCurrent valuePacketStage = iota
	stageAuto
	stageDelta
	stageDictionary
	stageExactTicks
	stagePreviousSlope
)

func packetFirstStage(stage valuePacketStage, kind columnType, places uint8) (floatProbeCodec, error) {
	switch stage {
	case stageCurrent:
		return layeredCurrent(kind, 16384, -1), nil
	case stageAuto:
		return reviewColumnCodec("auto", kind, columncodec.Options{Decimal: kind == floatColumn, Places: places}), nil
	case stageDelta:
		return temporalCodec("delta", kind, places, temporalDelta), nil
	case stageDictionary:
		if kind == floatColumn {
			return reviewColumnCodec("dictionary", kind, columncodec.Options{Decimal: true, Places: places, Strategy: columncodec.FloatDictionary}), nil
		}
	case stageExactTicks:
		if kind == floatColumn {
			return fieldExactTicks(16384, places), nil
		}
	case stagePreviousSlope:
		if kind == floatColumn {
			return newLayeredTickCodec("prior-slope", layeredTickOptions{mode: layeredD2, decimals: places, tileRows: temporalRows, planes: true, correct: true, splitHigh: true}), nil
		}
	}
	return floatProbeCodec{}, errBlock
}

type savedValuePacket struct {
	f   fixture
	raw []byte
}

func appendValueRecord(dst []byte, rows int, raw, encoded []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(rows))
	dst = binary.AppendUvarint(dst, uint64(len(raw)))
	dst = binary.AppendUvarint(dst, uint64(len(encoded)))
	dst = binary.LittleEndian.AppendUint32(dst, crc32.ChecksumIEEE(raw))
	return append(dst, encoded...)
}

// The seven fixed bytes identify the format, first stage and scalar schema.
// Total rows makes a truncation at an otherwise valid packet boundary visible.
func valueFileHeader(stage valuePacketStage, kind columnType, places uint8, rows int) []byte {
	return binary.AppendUvarint([]byte{'Q', 'V', 'P', 1, byte(stage), byte(kind), places}, uint64(rows))
}

func readValueFile(data []byte, codec *valuePacketCodec, visit func(raw []byte, values column) error) error {
	r := byteReader{b: data}
	h := r.take(7)
	if h == nil || !bytes.Equal(h[:4], []byte{'Q', 'V', 'P', 1}) || h[6] >= byte(len(decimalScales)) {
		return errBlock
	}
	kind := columnType(h[5])
	if kind != integerColumn && kind != floatColumn && kind != boolColumn {
		return errBlock
	}
	first, err := packetFirstStage(valuePacketStage(h[4]), kind, h[6])
	if err != nil {
		return err
	}
	left := r.uvarint()
	var buf []byte
	for left > 0 {
		rows, rawSize, size := r.uvarint(), r.uvarint(), r.uvarint()
		check := r.take(4)
		if r.err != nil || rows < 1 || rows > maxRows || rows > left || rawSize == 0 || rawSize > 64*rows+128 || size == 0 || size > uint64(len(r.b)) {
			return errBlock
		}
		body := r.take(int(size))
		if (body[0] == packetSeparate || body[0] == packetRoleZstd) && valuePacketStage(h[4]) != stageDelta {
			return errBlock
		}
		buf, err = codec.decode(buf, body, int(rows), int(rawSize))
		if err != nil || crc32.ChecksumIEEE(buf) != binary.LittleEndian.Uint32(check) {
			return errBlock
		}
		col, err := first.decode(buf, int(rows))
		if err != nil || col.rows() != int(rows) || col.kind != kind {
			return errBlock
		}
		if err := visit(buf, col); err != nil {
			return err
		}
		left -= rows
	}
	if r.err != nil || len(r.b) != 0 {
		return errBlock
	}
	return nil
}

type valueStudyResult struct {
	Window     string `json:"window"`
	PacketRows int    `json:"packet_rows"`
	Stage      string `json:"stage"`
	Rows       int    `json:"rows"`
	Packets    int    `json:"packets"`
	FirstBytes int    `json:"first_bytes"`
	DirectFile int    `json:"direct_file"`
	// An ideal model with no code-table cost. Sum packet by packet.
	IdealByteSaving int                         `json:"ideal_saving"`
	IdealRoleSaving int                         `json:"extra_ideal_role_saving,omitempty"`
	Methods         map[string]valueStudyMethod `json:"methods"`
	Rejected        string                      `json:"rejected,omitempty"`
}

type valueStudyMethod struct {
	File int `json:"file"`
	// Numeric tags are defined in value_packet_codec_test.go.
	Modes         [6]int          `json:"mode_counts"`
	PieceModes    []int           `json:"piece_mode_counts,omitempty"`
	RoleStreams   []valueRoleStat `json:"role_streams,omitempty"`
	Matched       int             `json:"matched_bytes,omitempty"`
	HuffmanInput  int             `json:"huffman_input,omitempty"`
	HuffmanStored int             `json:"huffman_stored,omitempty"`
	// Number of bytes copied by matches is measured on the actual Zstd payload.
}

type valueRoleStat struct {
	Input  int    `json:"input"`
	Stored int    `json:"stored"`
	Modes  [4]int `json:"modes"`
}

func (m *valueStudyMethod) recordZstd(encoded []byte, rawBytes int) error {
	var h zstdHuffmanBytes
	_, lit, rle, err := inspectZstdFrameDetails(encoded, &h)
	if err != nil || lit+rle > rawBytes {
		return errBlock
	}
	m.Matched += rawBytes - lit - rle
	m.HuffmanInput += h.input
	m.HuffmanStored += h.stored
	return nil
}

func runValueStudy(t *testing.T, src temporalSource, kind columnType, work workload, size int, stage valuePacketStage, codec, reader *valuePacketCodec, timers *bytes.Buffer) valueStudyResult {
	t.Helper()
	first, err := packetFirstStage(stage, kind, src.Places)
	if err != nil {
		t.Fatal(err)
	}
	result := valueStudyResult{Window: src.Name, PacketRows: size, Stage: first.name, Methods: make(map[string]valueStudyMethod)}
	var packets []savedValuePacket
	var ideal, splitSaving float64
	for _, block := range work.blocks {
		for start := 0; start < block.rows(); start += size {
			f := layeredSlice(block, start, min(block.rows(), start+size))
			raw, err := first.encode(f)
			if err != nil {
				t.Fatal(err)
			}
			packets = append(packets, savedValuePacket{f, bytes.Clone(raw)})
			bits := empiricalByteBits(raw)
			ideal += float64(len(raw)) - bits/8
			if stage == stageDelta {
				if err := codec.lanes.split(raw, f.rows()); err != nil {
					t.Fatal(err)
				}
				var parts float64
				for _, lane := range codec.lanes {
					parts += empiricalByteBits(lane)
				}
				splitSaving += (bits - parts) / 8
			}
			result.FirstBytes += len(raw)
			result.Rows += f.rows()
		}
	}
	result.Packets, result.IdealByteSaving, result.IdealRoleSaving = len(packets), int(math.Round(ideal)), int(math.Round(splitSaving))
	header := valueFileHeader(stage, kind, src.Places, result.Rows)
	result.DirectFile = len(header)
	for _, p := range packets {
		result.DirectFile += len(appendValueRecord(nil, p.f.rows(), p.raw, append([]byte{packetPlain}, p.raw...)))
	}
	methods := []valuePacketMethod{defaultZstd, literalZstd, wholeFSE}
	if stage == stageDelta {
		methods = append(methods, roleZstd, roleFSE, modelledRoles)
	} else if stage >= stageDictionary {
		// Prior alternatives from the repository: only the two standard Zstd arms.
		methods = []valuePacketMethod{defaultZstd, literalZstd}
	}
	for _, method := range methods {
		name := valuePacketMethods[method]
		var m valueStudyMethod
		file := bytes.Clone(header)
		var encoded []byte
		for _, p := range packets {
			encoded, err = codec.encode(encoded[:0], p.raw, p.f.rows(), method)
			if err != nil {
				t.Fatal(err)
			}
			m.Modes[encoded[0]]++
			if encoded[0] == packetZstd || encoded[0] == packetRoleZstd {
				n := len(p.raw)
				if encoded[0] == packetRoleZstd {
					n = len(codec.pooled)
				}
				if err := m.recordZstd(encoded[1:], n); err != nil {
					t.Fatal(err)
				}
			} else if encoded[0] == packetSeparate {
				lanes, err := unpackValueRoles(encoded[1:])
				if err != nil {
					t.Fatal(err)
				}
				if m.PieceModes == nil {
					m.PieceModes = make([]int, 4)
				}
				if method == modelledRoles && m.RoleStreams == nil {
					m.RoleStreams = make([]valueRoleStat, roleCount)
				}
				for i, lane := range lanes {
					if len(lane) > 0 {
						m.PieceModes[lane[0]]++
						if m.RoleStreams != nil {
							s := &m.RoleStreams[i]
							s.Input += len(codec.lanes[i])
							s.Stored += len(lane)
							s.Modes[lane[0]]++
						}
						if lane[0] == packetZstd {
							if err := m.recordZstd(lane[1:], len(codec.lanes[i])); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
			}
			file = appendValueRecord(file, p.f.rows(), p.raw, encoded)
		}
		path := filepath.Join(t.TempDir(), name+".qvp")
		if err := os.WriteFile(path, file, 0644); err != nil {
			t.Fatal(err)
		}
		again, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		at := 0
		err = readValueFile(again, reader, func(raw []byte, got column) error {
			if at >= len(packets) || !bytes.Equal(raw, packets[at].raw) {
				return errBlock
			}
			_, e := compare(packets[at].f.column, got, false)
			at++
			return e
		})
		if err != nil || at != len(packets) {
			t.Fatalf("%s/%s: recovered %d/%d packets: %v", first.name, name, at, len(packets), err)
		}
		m.File = len(again)
		result.Methods[name] = m
		if timers != nil {
			// Time the normal first-stage writer on the same original values. Copy,
			// framing, checksum and all second-stage work are inside the timed loop.
			archive := make([]byte, 0, len(file))
			encode := measureCooperativeCost(t, result.Rows, func() error {
				archive = append(archive[:0], header...)
				for _, p := range packets {
					raw, err := first.encode(p.f)
					if err != nil {
						return err
					}
					encoded, err = codec.encode(encoded[:0], raw, p.f.rows(), method)
					if err != nil {
						return err
					}
					archive = appendValueRecord(archive, p.f.rows(), raw, encoded)
				}
				return nil
			})
			decode := measureCooperativeCost(t, result.Rows, func() error { return readValueFile(again, reader, func([]byte, column) error { return nil }) })
			fmt.Fprintf(timers, "%s\t%s\t%s\t%d\t%d\t%.2f\t%.2f\t%s\n", src.Name, first.name, name, size, result.Rows, encode, decode, cooperativeTimingUnit)
		}
	}
	return result
}

func valuePacketSources(t testing.TB) (string, []temporalSource) {
	t.Helper()
	dir := os.Getenv("QV_VALUE_PACKET_INPUT")
	if dir == "" {
		t.Skip("export the dated input windows with temporal.py")
	}
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var sources []temporalSource
	if err := json.Unmarshal(b, &sources); err != nil || len(sources) == 0 {
		t.Fatal("invalid source manifest", err)
	}
	return dir, sources
}

func TestStandaloneValuePackets(t *testing.T) {
	dir, sources := valuePacketSources(t)
	codec, err := newValuePacketCodec()
	if err != nil {
		t.Fatal(err)
	}
	defer codec.close()
	reader, err := newValuePacketCodec()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.close()
	var results []valueStudyResult
	var times bytes.Buffer
	times.WriteString("window\tstage\tmethod\tpacket_rows\trows\tencode\tdecode\tunit\n")
	timing := os.Getenv("QV_VALUE_PACKET_CPU")
	for _, src := range sources {
		t.Run(src.Name, func(t *testing.T) {
			kind, ok := map[string]columnType{"float": floatColumn, "int": integerColumn, "bool": boolColumn}[src.Kind]
			if !ok {
				t.Fatal(src.Kind)
			}
			w := readTemporalWork(t, dir, src, "check", kind)
			stages := []valuePacketStage{stageCurrent, stageAuto}
			if !src.Categorical {
				stages = append(stages, stageDelta)
			}
			if kind == floatColumn {
				stages = append(stages, stageDictionary, stagePreviousSlope)
				exact, _ := packetFirstStage(stageExactTicks, kind, src.Places)
				if err := checkFieldValueRoundTrip(w, exact); err != nil {
					results = append(results, valueStudyResult{Window: src.Name, PacketRows: 4096, Stage: exact.name, Rejected: err.Error()})
				} else {
					stages = append(stages, stageExactTicks)
				}
			}
			for _, stage := range stages {
				var timer *bytes.Buffer
				if timing != "" && stage <= stageDelta {
					switch src.Name {
					case "tide-8518750", "active-power-winter", "active-power-2010july", "trade-quantity", "plaid-193-V":
						timer = &times
					}
				}
				results = append(results, runValueStudy(t, src, kind, w, 4096, stage, codec, reader, timer))
			}
			// Size sensitivity on three preselected shapes. Delta group size is 512 throughout.
			switch src.Name {
			case "tide-8518750", "active-power-2010july", "plaid-193-V":
				for _, size := range []int{1024, 8192} {
					results = append(results, runValueStudy(t, src, kind, w, size, stageDelta, codec, reader, nil))
				}
			}
		})
	}
	if path := os.Getenv("QV_VALUE_PACKET_RESULT"); path != "" && !t.Failed() {
		lines := make([][]byte, 0, len(results))
		for _, r := range results {
			line, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			lines = append(lines, line)
		}
		data := append([]byte("[\n"), bytes.Join(lines, []byte(",\n"))...)
		if err := os.WriteFile(path, append(data, ']', '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if timing != "" && !t.Failed() {
		if err := os.WriteFile(timing, times.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValuePacketRoundTripBoundaries(t *testing.T) {
	enc, err := newValuePacketCodec()
	if err != nil {
		t.Fatal(err)
	}
	defer enc.close()
	dec, err := newValuePacketCodec()
	if err != nil {
		t.Fatal(err)
	}
	defer dec.close()
	first, err := packetFirstStage(stageDelta, floatColumn, 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 2, 511, 512, 513, 4097} {
		f := fixture{column: column{kind: floatColumn, words: make([]uint64, n)}}
		for i := range f.words {
			f.words[i] = math.Float64bits(float64(i%13) / 1000)
			if i%127 == 0 {
				f.words[i] = math.Float64bits(40.326666666666704)
			}
		}
		f.words[0] = math.Float64bits(math.Copysign(0, -1))
		if n > 512 {
			f.words[512] = 0x7ff8000000000042
		}
		raw, err := first.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		if err = enc.lanes.split(raw, n); err != nil {
			t.Fatal(err)
		}
		joined, err := enc.lanes.restore(n, nil)
		if err != nil || !bytes.Equal(joined, raw) {
			t.Fatal("role split changed stage bytes", n, err)
		}
		for method := range valuePacketMethods {
			coded, err := enc.encode(nil, raw, n, valuePacketMethod(method))
			if err != nil {
				t.Fatal(err)
			}
			file := appendValueRecord(valueFileHeader(stageDelta, floatColumn, 3, n), n, raw, coded)
			err = readValueFile(file, dec, func(b []byte, got column) error {
				if !bytes.Equal(b, raw) {
					return errBlock
				}
				_, err := compare(f.column, got, false)
				return err
			})
			if err != nil {
				t.Fatalf("rows=%d method=%d: %v", n, method, err)
			}
			invalid := func([]byte, column) error { t.Fatal("invalid packet delivered values"); return nil }
			if readValueFile(file[:len(file)-1], dec, invalid) == nil {
				t.Fatal("truncated file accepted")
			}
			file[len(file)-len(coded)-1] ^= 1 // Change only the stored checksum.
			if readValueFile(file, dec, invalid) == nil {
				t.Fatal("damaged checksum accepted")
			}
		}
	}
}
