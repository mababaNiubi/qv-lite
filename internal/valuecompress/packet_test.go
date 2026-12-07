package valuecompress

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

// Assemble the reference bytes without using the writer's length fixup.
func referencePacket(rows, rawSize int, checksum uint32, tag byte, body []byte) []byte {
	dst := binary.AppendUvarint(nil, uint64(rows))
	dst = binary.AppendUvarint(dst, uint64(rawSize))
	dst = binary.AppendUvarint(dst, uint64(1+len(body)))
	dst = binary.LittleEndian.AppendUint32(dst, checksum)
	return append(append(dst, tag), body...)
}

func TestRecordWireFormat(t *testing.T) {
	// Captured plain record for an empty Bool column. The external row count
	// is zero even though the enclosed payload has a nine-byte header.
	raw := []byte{'Q', 'V', 'C', 1, 3, 0, 0, 0x80, 4}
	frozen := []byte{0, 9, 10, 0x19, 0x21, 0x98, 0xd5, 0, 'Q', 'V', 'C', 1, 3, 0, 0, 0x80, 4}
	for _, literals := range []bool{false, true} {
		enc := Encoder{CompressLiterals: literals}
		record, err := enc.AppendRecord(nil, raw, 0)
		if err != nil || !bytes.Equal(record, frozen) {
			t.Fatalf("empty column record: %x, %v", record, err)
		}
		payload, rows, err := DecodeRecord(frozen)
		if err != nil || rows != 0 || !bytes.Equal(payload, raw) || cap(payload) != len(raw) {
			t.Fatal("frozen record", rows, err)
		}
		var plain, compressed, shortened bool
		for _, tc := range []struct {
			rows int
			raw  []byte
		}{
			{17, []byte{0xde, 0xad, 0xbe}}, // A payload can have any schema.
			{300, bytes.Repeat([]byte{7, 4, 9}, 6000)},
			{maxRecordRows, make([]byte, 65536)},
		} {
			tag, body := packetZstd, AppendZstdFrame(nil, tc.raw, literals)
			if len(body) >= len(tc.raw) {
				tag, body, plain = packetPlain, tc.raw, true
			} else {
				compressed = true
				frameLen := binary.AppendUvarint(nil, uint64(1+len(body)))
				plainLen := binary.AppendUvarint(nil, uint64(1+len(tc.raw)))
				shortened = shortened || len(frameLen) < len(plainLen)
			}
			prefix := []byte("previous record")
			dst := bytes.Repeat([]byte{0xff}, len(prefix)+len(tc.raw)+64)
			copy(dst, prefix)
			got, err := enc.AppendRecord(dst[:len(prefix)], tc.raw, tc.rows)
			want := referencePacket(tc.rows, len(tc.raw), crc32.ChecksumIEEE(tc.raw), tag, body)
			if err != nil || !bytes.Equal(got, append(bytes.Clone(prefix), want...)) {
				t.Fatalf("changed prefix or wire format for %d rows: %v", tc.rows, err)
			}
			payload, rows, err := DecodeRecord(got[len(prefix):])
			if err != nil || rows != tc.rows || !bytes.Equal(payload, tc.raw) {
				t.Fatalf("payload or row count changed for %d rows: %v", tc.rows, err)
			}
		}
		if !plain || !compressed || !shortened {
			t.Fatal("missing plain, compressed or shortened length field case")
		}
	}
}

func TestRecordReuseAndRetry(t *testing.T) {
	for _, name := range []string{"zstd", "zstd-literals"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			enc := Encoder{CompressLiterals: name == "zstd-literals"}
			input := bytes.Repeat([]byte(name), 4096)
			saved, err := enc.AppendRecord(nil, input, 123)
			if err != nil {
				t.Fatal(err)
			}
			for i := range 20 {
				if _, err := enc.AppendRecord(nil, []byte{byte(i)}, 1); err != nil {
					t.Fatal(err)
				}
				got, rows, err := DecodeRecord(saved)
				if err != nil || rows != 123 || !bytes.Equal(got, input) {
					t.Fatal("saved record changed after reuse", err)
				}
			}
			prefix := []byte("prefix")
			for _, rows := range []int{-1, maxRecordRows + 1} {
				if out, err := enc.AppendRecord(prefix, input, rows); !errors.Is(err, ErrRecord) || !bytes.Equal(out, prefix) {
					t.Fatal("invalid row count", rows, err)
				}
			}
			if out, err := enc.AppendRecord(prefix, nil, 0); !errors.Is(err, ErrRecord) || !bytes.Equal(out, prefix) {
				t.Fatal("empty payload", err)
			}
		})
	}
}

func TestRecordRejectsDamage(t *testing.T) {
	raw := []byte("payload")
	sum := crc32.ChecksumIEEE(raw)
	record := referencePacket(1, len(raw), sum, packetPlain, raw)
	frame := AppendZstdFrame(nil, raw, true)
	for i := range record {
		if _, _, err := DecodeRecord(record[:i]); !errors.Is(err, ErrRecord) {
			t.Fatalf("truncation at %d: %v", i, err)
		}
	}
	for _, b := range [][]byte{
		append(bytes.Clone(record), 0),
		referencePacket(maxRecordRows+1, len(raw), sum, packetPlain, raw),
		referencePacket(1, len(raw)+1, sum, packetPlain, raw),
		referencePacket(1, 0, sum, packetPlain, raw),
		referencePacket(1, len(raw), sum^1, packetPlain, raw),
		referencePacket(1, len(raw), sum, 2, raw),
		referencePacket(1, len(raw), sum, packetZstd, frame[:len(frame)-1]),
		referencePacket(1, len(raw)-1, sum, packetZstd, frame),
		referencePacket(1, maxPayloadBytes+1, sum, packetZstd, frame),
		bytes.Repeat([]byte{0xff}, binary.MaxVarintLen64),
	} {
		if _, _, err := DecodeRecord(b); !errors.Is(err, ErrRecord) {
			t.Fatalf("accepted corrupt record %x: %v", b, err)
		}
	}
}
