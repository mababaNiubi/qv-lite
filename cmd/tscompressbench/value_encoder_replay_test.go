package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/valuecompress"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func TestDecimalTicksThroughRecord(t *testing.T) {
	var first columncodec.Encoder
	var second valuecompress.Encoder
	negative := int64(-1250)
	ticks := []uint64{50001, uint64(negative), 50003}
	prefix := []byte("prefix")
	if out, err := first.AppendDecimalTicks(prefix, ticks, 20); !errors.Is(err, columncodec.ErrColumn) || !bytes.Equal(out, prefix) {
		t.Fatal("invalid scale altered output", err)
	}
	payload, err := first.AppendDecimalTicks(nil, ticks, 3)
	if err != nil {
		t.Fatal(err)
	}
	// Only the schema-aware reader can detect a plausible but wrong row count.
	for _, rows := range []int{len(ticks), len(ticks) - 1} {
		record, err := second.AppendRecord(nil, payload, rows)
		if err != nil {
			t.Fatal(err)
		}
		raw, n, err := valuecompress.DecodeRecord(record)
		if err != nil || n != rows || !bytes.Equal(raw, payload) {
			t.Fatal("record round trip", err)
		}
		col, err := columncodec.DecodeRows(raw, n)
		if rows != len(ticks) {
			if !errors.Is(err, columncodec.ErrFormat) {
				t.Fatal("accepted inconsistent row count", err)
			}
			continue
		}
		if err != nil || col.Kind != columncodec.Float64 || col.Rows() != len(ticks) {
			t.Fatal("tick column", err)
		}
		for i, q := range ticks {
			if col.Words[i] != math.Float64bits(float64(int64(q))/1000) {
				t.Fatalf("wrong float bits at row %d", i)
			}
		}
	}
}

// Compare the packaged API with the original QVP record builder and its
// independently configured Zstd writers on the same public check windows.
func TestPackagedValuePackets(t *testing.T) {
	dir, sources := valuePacketSources(t)
	ref, err := newValuePacketCodec()
	if err != nil {
		t.Fatal(err)
	}
	defer ref.close()
	schemas := map[string]struct {
		bench columnType
		value columncodec.Kind
	}{
		"bool":  {boolColumn, columncodec.Bool},
		"int":   {integerColumn, columncodec.Int64},
		"float": {floatColumn, columncodec.Float64},
	}
	var first columncodec.Encoder
	encoders := [2]valuecompress.Encoder{{}, {CompressLiterals: true}}
	var total [2]int
	var rows, packets int
	var raw, buf []byte
	digest := sha256.New()
	for _, src := range sources {
		schema, ok := schemas[src.Kind]
		if !ok {
			t.Fatal(src.Kind)
		}
		work := readTemporalWork(t, dir, src, "check", schema.bench)
		opts := columncodec.Options{Decimal: schema.value == columncodec.Float64, Places: src.Places}
		var sizes [2]int
		var windowRows int
		for _, block := range work.blocks {
			for i := 0; i < block.rows(); i += 4096 {
				f := layeredSlice(block, i, min(block.rows(), i+4096))
				input := columncodec.Column{Kind: schema.value, Words: f.words, Valid: f.valid}
				raw, err = first.Append(raw[:0], input, opts)
				if err != nil {
					t.Fatal(src.Name, err)
				}
				digest.Write(binary.AppendUvarint(nil, uint64(len(raw))))
				digest.Write(raw)
				for j, method := range [...]valuePacketMethod{defaultZstd, literalZstd} {
					body, err := ref.encode(nil, raw, f.rows(), method)
					if err != nil {
						t.Fatal(src.Name, err)
					}
					want := appendValueRecord(nil, f.rows(), raw, body)
					buf, err = encoders[j].AppendRecord(buf[:0], raw, f.rows())
					if err != nil || !bytes.Equal(buf, want) {
						t.Fatalf("%s row %d, %s: record differs from reference: %v", src.Name, windowRows, valuePacketMethods[method], err)
					}
					restored, storedRows, err := valuecompress.DecodeRecord(buf)
					if err != nil || !bytes.Equal(restored, raw) {
						t.Fatal(src.Name, "payload mismatch", err)
					}
					got, err := columncodec.DecodeRows(restored, storedRows)
					if err != nil || got.Kind != input.Kind {
						t.Fatal(src.Name, "packet decode", err)
					}
					if _, err := compare(f.column, column{kind: schema.bench, words: got.Words, valid: got.Valid}, false); err != nil {
						t.Fatal(src.Name, err)
					}
					sizes[j] += len(buf)
				}
				windowRows += f.rows()
				packets++
			}
		}
		header := len(valueFileHeader(stageAuto, schema.bench, src.Places, windowRows))
		for i := range sizes {
			sizes[i] += header
			total[i] += sizes[i]
		}
		rows += windowRows
		t.Logf("%s: %d rows, %d / %d bytes including file header", src.Name, windowRows, sizes[0], sizes[1])
	}
	t.Logf("%d windows, %d rows, %d records per setting: %d / %d bytes", len(sources), rows, packets, total[0], total[1])
	t.Logf("first-stage SHA-256 %x", digest.Sum(nil))
}

func replayZstdEncoder(name string) func([]byte) []byte {
	compressLiterals := name == "zstd-literals"
	return func(raw []byte) []byte {
		return valuecompress.AppendZstdFrame(nil, raw, compressLiterals)
	}
}

func TestValueReplayZstdProfiles(t *testing.T) {
	// Each aligned pair occurs once. Huffman coding can shrink the limited
	// alphabet even though there are no four-byte matches for LZ to copy.
	var raw []byte
	for high := byte(0); high < 32; high++ {
		for low := byte(32); low < 64; low++ {
			raw = append(raw, high, low)
		}
	}
	ref, err := newValuePacketCodec()
	if err != nil {
		t.Fatal(err)
	}
	defer ref.close()
	standard, literal := ref.standard.EncodeAll(raw, nil), ref.literal.EncodeAll(raw, nil)
	if bytes.Equal(standard, literal) {
		t.Fatal("fixture must distinguish the two Zstd settings")
	}
	for _, tc := range []struct {
		name string
		want []byte
	}{{"zstd", standard}, {"zstd-literals", literal}} {
		if got := replayZstdEncoder(tc.name)(raw); !bytes.Equal(got, tc.want) {
			t.Errorf("%s produced %d bytes, expected its %d-byte Zstd frame", tc.name, len(got), len(tc.want))
		}
	}
}

// Benchmark the value encoder and the value packet Zstd writers.
// Packet sizes include the optional plain representation and QVP
// framing. Timing covers the codec calls in memory, outside the file layer.
func BenchmarkValueEncoderReplay(b *testing.B) {
	for _, name := range []string{"zstd", "zstd-literals"} {
		b.Run(name, func(b *testing.B) { benchmarkValueEncoderReplay(b, name) })
	}
}

func benchmarkValueEncoderReplay(b *testing.B, name string) {
	dir, sources := valuePacketSources(b)
	type packet struct {
		first floatProbeCodec
		input fixture
		raw   []byte
		frame []byte // nil when storing raw is cheaper or tied
	}
	var packets []packet
	var rows, fileBytes int
	encode := replayZstdEncoder(name)
	decoder := tsdb.ZstdCompressor{}
	digest := sha256.New()
	for _, src := range sources {
		kind, ok := map[string]columnType{"float": floatColumn, "int": integerColumn, "bool": boolColumn}[src.Kind]
		if !ok {
			b.Fatal(src.Kind)
		}
		first, err := packetFirstStage(stageAuto, kind, src.Places)
		if err != nil {
			b.Fatal(err)
		}
		w := readTemporalWork(b, dir, src, "check", kind)
		startBytes, startPacket := fileBytes, len(packets)
		windowRows := 0
		for _, block := range w.blocks {
			for i := 0; i < block.rows(); i += 4096 {
				f := layeredSlice(block, i, min(block.rows(), i+4096))
				raw, err := first.encode(f)
				if err != nil {
					b.Fatal(src.Name, err)
				}
				frame := encode(raw)
				stored := appendShorterPacket(nil, raw, frame, packetZstd)
				plain := raw
				if stored[0] == packetPlain {
					frame = nil
				} else {
					plain, err = decoder.Decode(frame)
					if err != nil || !bytes.Equal(plain, raw) {
						b.Fatalf("%s: invalid Zstd round trip: %v", src.Name, err)
					}
				}
				got, err := first.decode(plain, f.rows())
				if err != nil {
					b.Fatal(src.Name, err)
				}
				if _, err := compare(f.column, got, false); err != nil {
					b.Fatal(src.Name, err)
				}
				digest.Write(binary.AppendUvarint(nil, uint64(len(raw))))
				digest.Write(raw)
				fileBytes += len(appendValueRecord(nil, f.rows(), raw, stored))
				windowRows += f.rows()
				packets = append(packets, packet{first, f, bytes.Clone(raw), frame})
			}
		}
		fileBytes += len(valueFileHeader(stageAuto, kind, src.Places, windowRows))
		if testing.Verbose() {
			b.Logf("profile=%s window=%s rows=%d packets=%d stored=%d", name, src.Name,
				windowRows, len(packets)-startPacket, fileBytes-startBytes)
		}
		rows += windowRows
	}
	b.Logf("%d windows, %d rows, %d packets, %d stored bytes, first-stage SHA-256 %x",
		len(sources), rows, len(packets), fileBytes, digest.Sum(nil))
	for _, stages := range []string{"QVC", "QVC+Zstd"} {
		if stages == "QVC" && name != "zstd" {
			continue // Both profiles use the same first stage.
		}
		b.Run("encode/"+stages, func(b *testing.B) {
			start := cooperativeCounter(b)
			for b.Loop() {
				for _, p := range packets {
					raw, err := p.first.encode(p.input)
					if err != nil {
						b.Fatal(err)
					}
					if stages == "QVC+Zstd" {
						encode(raw)
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(rows), "ns/row")
			b.ReportMetric(float64(cooperativeCounter(b)-start)/float64(b.N)/float64(rows), cooperativeTimingUnit)
		})
		b.Run("decode/"+stages, func(b *testing.B) {
			start := cooperativeCounter(b)
			for b.Loop() {
				for _, p := range packets {
					raw := p.raw
					if stages == "QVC+Zstd" && p.frame != nil {
						var err error
						if raw, err = decoder.Decode(p.frame); err != nil {
							b.Fatal(err)
						}
					}
					if _, err := p.first.decode(raw, p.input.rows()); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(rows), "ns/row")
			b.ReportMetric(float64(cooperativeCounter(b)-start)/float64(b.N)/float64(rows), cooperativeTimingUnit)
		})
	}
}
