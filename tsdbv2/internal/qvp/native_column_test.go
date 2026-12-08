package qvp

import (
	"errors"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

func TestDenseNativeValueColumn(t *testing.T) {
	for kind, values := range map[columncodec.Kind][]uint64{
		columncodec.Int64: {1 << 63, 1<<63 - 1, 1<<53 + 1, ^uint64(0), 0},
		columncodec.Bool:  {0, 1, 1, 0},
	} {
		e := columnEncoder{kind: kind}
		b, err := e.appendWords(nil, values)
		if err != nil {
			t.Fatal(err)
		}
		out, err := DecodeValueWords(b, len(values), kind)
		if err != nil || !slices.Equal(out, values) {
			t.Fatalf("kind %d: %v %x", kind, err, out)
		}
		if _, err := DecodeValueColumn(b, len(values), nil); !errors.Is(err, disk.ErrCorrupt) {
			t.Fatalf("kind %d accepted by float reader: %v", kind, err)
		}
	}
	e := columnEncoder{kind: columncodec.Bool}
	if _, err := e.appendWords(nil, []uint64{2}); err == nil {
		t.Fatal("accepted noncanonical boolean")
	}
}
