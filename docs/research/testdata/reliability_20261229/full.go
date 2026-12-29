package engine

import (
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestReliabilityFull(t *testing.T) {
	root := os.Getenv("QV2_SCRATCH")
	if root == "" {
		t.Fatal("dedicated 128 MiB test volume required")
	}
	// Only run against the explicitly labelled small scratch volume.
	var label [64]uint16
	vol, err := syscall.UTF16PtrFromString(filepath.VolumeName(root) + string(os.PathSeparator))
	if err != nil {
		t.Fatal(err)
	}
	dll := syscall.NewLazyDLL("kernel32.dll")
	var capacity uint64
	ok, _, _ := dll.NewProc("GetVolumeInformationW").Call(uintptr(unsafe.Pointer(vol)), uintptr(unsafe.Pointer(&label[0])), 64, 0, 0, 0, 0, 0)
	valid, _, _ := dll.NewProc("GetDiskFreeSpaceExW").Call(uintptr(unsafe.Pointer(vol)), 0, uintptr(unsafe.Pointer(&capacity)), 0)
	if ok == 0 || valid == 0 || syscall.UTF16ToString(label[:]) != "QV2TESTONLY" || capacity > 128<<20 || capacity < 100<<20 {
		t.Fatal("invalid scratch volume")
	}
	opts := Options{PartitionInterval: 100 * time.Millisecond, FlushInterval: -1}
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	full := func(e error) bool { return errors.Is(e, syscall.Errno(112)) || errors.Is(e, syscall.Errno(39)) }
	const total = 300000
	point := func(i int) Point { return Point{"meter", int64(i) * 1000, math.Sqrt(float64(i))} }
	if mode := os.Getenv("QV2_CASE"); mode != "" {
		s, e := OpenStore(filepath.Join(root, "store"), opts)
		check(e)
		d, e := s.CreateDatabase("x")
		check(e)
		check(d.CreateFloatTable("t", 0))
		b := make([]Point, 1000)
		write := func(start int) error {
			for j := range b {
				b[j] = point(start + j)
			}
			return d.WriteFloatBatch("t", b)
		}
		for i := 1; i <= total; i += 1000 {
			check(write(i))
			if i == 99001 {
				check(d.Flush("t"))
			}
		}
		if mode == "series" {
			for j := range b {
				b[j] = Point{fmt.Sprintf("sensor/%06d", j), 200000000, float64(j)}
			}
			check(d.WriteFloatBatch("t", b))
		}
		check(d.Sync())
		_, e = d.Expire("t", 50000000)
		check(e)
		f, e := os.OpenFile(filepath.Join(root, "fill"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		check(e)
		var size int
		for _, n := range []int{1 << 20, 4096} {
			buf := make([]byte, n)
			for size < 128<<20 {
				m, err := f.Write(buf)
				size += m
				if full(err) {
					break
				}
				check(err)
			}
		}
		check(f.Close())
		if size >= 128<<20 {
			t.Fatal("wrong volume")
		}
		cut := 50000
		switch mode {
		case "wal":
			for i := total + 1; i <= total+50000; i += 1000 {
				e = write(i)
				if e == nil {
					e = d.Sync()
				}
				if e != nil {
					break
				}
			}
		case "flush", "series":
			e = d.Flush("t")
		case "expire":
			for i := cut + 1; i < 54096; i++ {
				_, e = d.Expire("t", int64(i)*1000)
				if e != nil {
					break
				}
				cut = i
			}
		}
		fmt.Printf("failed=%v filled=%d cut=%d\n", e, size, cut)
		if !full(e) {
			t.Fatal("expected disk full", e)
		}
		if mode == "wal" && d.Sync() == nil {
			t.Fatal("lost wal failure")
		}
		check(os.WriteFile(os.Getenv("QV2_ACK"), []byte(fmt.Sprint(cut)), 0600))
		os.Exit(37)
	}
	for _, mode := range []string{"wal", "flush", "expire", "series"} {
		t.Run(mode, func(t *testing.T) {
			check := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			dir, e := os.MkdirTemp(root, "full-")
			check(e)
			ack := filepath.Join(t.TempDir(), "ack")
			cmd := exec.Command(os.Args[0], "-test.run=^TestReliabilityFull$", "-test.timeout=60s")
			cmd.Env = append(os.Environ(), "QV2_CASE="+mode, "QV2_ACK="+ack)
			cmd.Env = append(cmd.Env, "QV2_SCRATCH="+dir)
			out, err := cmd.CombinedOutput()
			t.Log(string(out))
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 37 {
				t.Fatal(err)
			}
			check(os.Remove(filepath.Join(dir, "fill")))
			buf, e := os.ReadFile(ack)
			check(e)
			var cut int
			_, e = fmt.Sscan(string(buf), &cut)
			check(e)
			for pass := 0; pass < 2; pass++ {
				s, e := OpenStore(filepath.Join(dir, "store"), opts)
				check(e)
				d, e := s.Database("x")
				check(e)
				a, e := d.QueryFloat("t", "meter", 0, total*1000)
				check(e)
				if len(a) != total-cut+1 {
					t.Fatalf("cut=%d got=%d", cut, len(a))
				}
				for j, v := range a {
					p := point(j + cut)
					if v.Tms != p.Timestamp || math.Float64bits(v.V) != math.Float64bits(p.Value) {
						t.Fatal(j, v)
					}
				}
				if mode == "series" {
					for j := 0; j < 1000; j++ {
						v, ok, e := d.QueryLatestFloat("t", fmt.Sprintf("sensor/%06d", j))
						if e != nil || !ok || v.Tms != 200000000 || v.V != float64(j) {
							t.Fatal(j, v, e)
						}
					}
				}
				if pass == 0 {
					check(d.WriteFloat("t", "meter", 1<<40, 123))
					check(d.Sync())
				} else {
					v, ok, e := d.QueryLatestFloat("t", "meter")
					if !ok || e != nil || v.Tms != 1<<40 || v.V != 123 {
						t.Fatal(v, e)
					}
				}
				check(s.Close())
			}
			check(os.RemoveAll(dir))
		})
	}
}
