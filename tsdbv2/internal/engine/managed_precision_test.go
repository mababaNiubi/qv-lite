package engine

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"testing"
)

func TestManagedPrecisionWALAndArchive(t *testing.T) {
	const child = "QV2_HIGH_PRECISION_REPLAY"
	cases := []struct {
		name        string
		places      int
		input, want float64
	}{
		{"nine", 9, 0.12345678967, 0.123456790},
		{"nineteen", 19, 1.23456789e-12, 1.2345679e-12},
		{"large", 19, math.MaxFloat64, math.MaxFloat64},
	}
	check := func(tab FloatTable, want float64) {
		t.Helper()
		v, ok, err := tab.QueryLatest("tag")
		if err != nil || !ok || math.Float64bits(v.V) != math.Float64bits(want) {
			t.Fatalf("read %.20g, %t, %v; want %.20g", v.V, ok, err, want)
		}
	}
	if dir := os.Getenv(child); dir != "" {
		s, err := OpenStore(dir, Options{FlushInterval: -1})
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.CreateDatabase("db")
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range cases {
			tab, err := d.CreateFloatTable(tc.name, tc.places)
			if err != nil {
				t.Fatal(err)
			}
			if err := tab.Write("tag", 1, tc.input); err != nil {
				t.Fatal(err)
			}
			check(tab, tc.want)
			if err := tab.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		os.Exit(41)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestManagedPrecisionWALAndArchive$")
	cmd.Env = append(os.Environ(), child+"="+dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 41 {
		t.Fatalf("child: %v\n%s", err, output)
	}
	for range 2 {
		s, err := OpenStore(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.Database("db")
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range cases {
			tab, err := d.FloatTable(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			check(tab, tc.want)
			if err := tab.Flush(); err != nil {
				t.Fatal(err)
			}
			check(tab, tc.want)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
