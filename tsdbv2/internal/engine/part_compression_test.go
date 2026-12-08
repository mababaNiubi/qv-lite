package engine

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func TestFrameCompressionFollowsChangingData(t *testing.T) {
	random := make([]byte, 16<<10)
	rng := rand.New(rand.NewPCG(3, 8))
	for i := 0; i < len(random); i += 8 {
		binary.LittleEndian.PutUint64(random[i:], rng.Uint64())
	}
	repeated := bytes.Repeat([]byte("abcd"), len(random)/4)
	for _, workers := range []int{0, 3} {
		t.Run(strconv.Itoa(workers), func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "data"), 0o755); err != nil {
				t.Fatal(err)
			}
			store, err := openPartStore(dir, Options{CompressWorkers: workers})
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			pool := store.compressionPool()
			if pool != nil {
				defer pool.close()
			}
			w := store.newWriter(0, pool)
			defer w.abort()
			var want [][]byte
			for _, data := range [][]byte{random, repeated, random} {
				for range 4 {
					w.raw = append(w.raw[:0], data...)
					w.emitFrame()
					want = append(want, data)
				}
				if pool != nil {
					pool.drain()
				}
				if w.fastFrame != bytes.Equal(data, random) {
					t.Fatalf("wrong encoder selection after compressed length %d", w.compLens[len(w.compLens)-1])
				}
			}
			span, err := store.archives.Append(partRef{ID: w.id, Partition: w.pid}, w.image, false, false)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(span.Reader())
			if err != nil {
				t.Fatal(err)
			}
			p := &part{f: bytes.NewReader(body), dec: store.decoder, dirOff: w.pos}
			pos := int64(qvp.HeaderSize)
			for i, n := range w.compLens {
				p.foff = append(p.foff, pos)
				codec := body[pos+12]
				if bytes.Equal(want[i], random) {
					if codec != qvp.PlainFrame || int(n) != len(random) {
						t.Fatalf("frame %d expanded incompressible input: codec %d, bytes %d", i, codec, n)
					}
				} else if codec != qvp.ZstdFrame || int(n) >= len(repeated) {
					t.Fatalf("frame %d missed recurring values: codec %d, bytes %d", i, codec, n)
				}
				pos += qvp.FrameHeaderSize + int64(n)
			}
			var buf readBuf
			for i, data := range want {
				got, err := p.frame(i, &buf)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("read frame %d: %v", i, err)
				}
			}
		})
	}
}
