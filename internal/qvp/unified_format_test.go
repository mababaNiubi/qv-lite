package qvp

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/disk"
	"github.com/mababaNiubi/qv-lite/internal/qvp/archive"
)

func TestUnifiedPartFlags(t *testing.T) {
	for _, kind := range []columncodec.Kind{columncodec.Float64, columncodec.Int64, columncodec.Bool, columncodec.String, Dynamic, Structure} {
		for _, short := range []bool{false, true} {
			ref := archive.Ref{ID: 1}
			l := Layout{Kind: kind, Flush: true, ShortGroups: short, DirOff: HeaderSize}
			if kind == Dynamic || kind == Structure {
				l.SchemaRevision = 1
			}
			data := append(l.Header(ref, PlainFrame, &Directory{}), l.Footer()...)
			if data[4] != Version {
				t.Fatal(kind, short)
			}
			read := func() (Layout, error) { return ReadLayout(bytes.NewReader(data), int64(len(data)), "test", ref) }
			got, err := read()
			if short && VariablePayload(kind) {
				if !errors.Is(err, disk.ErrCorrupt) {
					t.Fatal(kind, err)
				}
				continue
			}
			if err != nil || got != l {
				t.Fatal(kind, got, err)
			}
			if err = RelocateHeader(data[:HeaderSize], ref, 2); err != nil {
				t.Fatal(err)
			}
			ref.ID = 2
			l.Flush = false
			if got, err = read(); err != nil || got != l {
				t.Fatal(kind, got, err)
			}
			data[7] |= 128
			binary.LittleEndian.PutUint32(data[76:], disk.CRC32C(data[:76]))
			if _, err = read(); !errors.Is(err, disk.ErrCorrupt) {
				t.Fatal(kind, err)
			}
		}
	}
}
