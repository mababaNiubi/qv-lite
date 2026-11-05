package tsdb

import (
	"bytes"
	"testing"
)

// Sparse and regular series may never initialize the packed encoder; changing
// encoding modes across segments must still preserve the existing wire format.
func TestTimeEncoderMixedModesAfterReset(t *testing.T) {
	encoder := NewTimeEncoder(32)
	for _, times := range [][]int64{
		{9999},
		{1000, 2000, 3000},
		{1000, 2100, 3500, 4700},
		{1, 1 << 61, (1 << 61) + 7},
		{},
		{9999},
	} {
		encoder.Reset()
		for _, timestamp := range times {
			encoder.Write(timestamp)
		}
		encoded, err := encoder.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		if len(times) == 1 {
			// Original packed-singleton representation, including its divisor.
			want := []byte{0x1c, 0, 0, 0, 0, 0, 0, 0x27, 0x0f}
			if !bytes.Equal(encoded, want) {
				t.Fatalf("singleton wire format: %x, want %x", encoded, want)
			}
		}
		decoder := &TimeDecoder{}
		decoder.Init(encoded)
		assertDecodeTimestamps(t, decoder, times)
	}
}
