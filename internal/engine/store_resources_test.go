package engine

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

func checkResource(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func awaitResources(t *testing.T, s *Store, ready func(StoreResources) bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ready(s.Resources()) {
		if time.Now().After(deadline) {
			t.Fatalf("resources did not settle: %+v", s.Resources())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestResourcePoolIsolation(t *testing.T) {
	p := &framePool{limit: 8}
	a, b := newFrameCache(6), newFrameCache(6)
	a.pool = p
	b.pool = p
	ref := partRef{ID: 1}
	a.add(ref, 1, []byte("aaaa"))
	b.add(ref, 1, []byte("bbbb"))
	if v, _ := a.get(ref, 1); string(v) != "aaaa" {
		t.Fatal(v)
	}
	b.add(ref, 2, []byte("ccc"))
	if _, ok := b.get(ref, 1); ok || p.used != 7 {
		t.Fatal(p.used)
	}
	a.add(ref, 2, []byte("dddd"))
	if a.size() != 4 || p.used != 7 {
		t.Fatal(p.used)
	}
	b.clear()
	a.clear()
	if p.used != 0 || p.order.Len() != 0 {
		t.Fatal(p.used)
	}
}

func TestResourceIdleHandles(t *testing.T) {
	s, e := OpenStore(t.TempDir(), Options{TableIdleTimeout: 30 * time.Millisecond, StoreFrameCacheBytes: 1 << 16})
	checkResource(t, e)
	defer s.Close()
	d, e := s.CreateDatabase("d")
	checkResource(t, e)
	checkResource(t, d.CreateFloatTable("f", 0))
	refs, e := d.PrepareTags("f", []string{"a", "b"})
	checkResource(t, e)
	awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables == 0 })
	if _, _, err := d.QueryLatestFloat("f", "b"); err != nil {
		t.Fatal("prepared name lost", err)
	}
	checkResource(t, d.WriteFloat("f", "other", 1, 7))
	checkResource(t, d.WriteFloatBatchRefs([]RefPoint{{refs[1], 1, 2}, {refs[0], 1, 3}}))
	awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables == 0 })
	checkResource(t, d.WriteFloatRef(refs[1], 2, 4))
	checkResource(t, s.CloseDatabase("d"))
	if r := s.Resources(); r.ResidentTables != 0 || r.OpenDatabases != 0 || r.CachedFrameBytes != 0 {
		t.Fatal(r)
	}
	if e = d.WriteFloatRef(refs[0], 2, 9); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
	d, e = s.Database("d")
	checkResource(t, e)
	if e = d.WriteFloatRef(refs[0], 2, 9); !errors.Is(e, ErrInvalidSeriesRef) {
		t.Fatal(e)
	}
	got, e := d.QueryFloat("f", "b", 0, 3)
	checkResource(t, e)
	if len(got) != 2 || got[0].V != 2 || got[1].V != 4 {
		t.Fatal(got)
	}
}

func TestResourceEvictWhileWriting(t *testing.T) {
	s, e := OpenStore(t.TempDir(), Options{MaxResidentTables: 2, WriteBufferBytes: 8 << 20})
	checkResource(t, e)
	defer s.Close()
	d, e := s.CreateDatabase("x")
	checkResource(t, e)
	checkResource(t, d.CreateFloatTable("cold", 0))
	c, e := d.resolveExistingTable("cold")
	checkResource(t, e)
	hold, entered := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	c.CommitHook = func(step CommitStep) error {
		if step == StepSealed {
			close(entered)
			<-hold
		}
		return nil
	}
	checkResource(t, d.WriteFloat("cold", "a", 1, 8))
	c.unpin()
	checkResource(t, d.CreateFloatTable("hot", 0))
	checkResource(t, d.CreateBoolTable("more"))
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no eviction")
	}
	done := make(chan error, 1)
	go func() { done <- d.WriteFloat("cold", "a", 2, 9) }()
	hot := make(chan error, 1)
	go func() {
		e := d.WriteFloat("hot", "v", 1, 5)
		if e == nil {
			_, _, e = d.QueryLatestFloat("hot", "v")
		}
		hot <- e
	}()
	select {
	case e = <-hot:
		checkResource(t, e)
	case <-time.After(4 * time.Second):
		t.Fatal("unrelated table blocked")
	}
	select {
	case <-done:
		t.Fatal("reopened before close")
	default:
	}
	release()
	checkResource(t, <-done)
	got, e := d.QueryFloat("cold", "a", 0, 3)
	checkResource(t, e)
	if len(got) != 2 || got[0].V != 8 || got[1].V != 9 {
		t.Fatal(got)
	}
}

func TestResourceFailureRecovery(t *testing.T) {
	for _, step := range []CommitStep{StepPartsRenamed, StepManifestCommitted} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			dir := t.TempDir()
			s, e := OpenStore(dir, Options{MaxResidentTables: 1})
			checkResource(t, e)
			d, e := s.CreateDatabase("d")
			checkResource(t, e)
			checkResource(t, d.CreateIntTable("a"))
			sentinel := errors.New("injected")
			a, e := d.resolveExistingTable("a")
			checkResource(t, e)
			a.CommitHook = func(at CommitStep) error {
				if at == step {
					return sentinel
				}
				return nil
			}
			checkResource(t, d.WriteInt("a", "x", 1, 7))
			checkResource(t, d.Sync())
			a.unpin()
			checkResource(t, d.CreateIntTable("b"))
			awaitResources(t, s, func(r StoreResources) bool { return r.EvictionErrors > 0 })
			if e = d.WriteInt("a", "x", 2, 8); !errors.Is(e, sentinel) {
				t.Fatal(e)
			}
			if e = s.Close(); !errors.Is(e, sentinel) {
				t.Fatal(e)
			}
			s, e = OpenStore(dir, Options{})
			checkResource(t, e)
			defer s.Close()
			d, e = s.Database("d")
			checkResource(t, e)
			v, ok, e := d.QueryLatestInt("a", "x")
			if e != nil || !ok || v.V != 7 {
				t.Fatal(v, ok, e)
			}
		})
	}
}

func TestResourceConcurrent(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MaxResidentTables: 2, StoreFrameCacheBytes: 4096, WriteBufferBytes: 8 << 20, WALBudgetBytes: 1 << 15}
	s, e := OpenStore(dir, opts)
	checkResource(t, e)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		d, e := s.CreateDatabase(fmt.Sprint(i))
		checkResource(t, e)
		for j := 0; j < 3; j++ {
			name := fmt.Sprint(j)
			checkResource(t, d.CreateFloatTable(name, 0))
			ref, e := d.PrepareTag(name, "v")
			checkResource(t, e)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; k < 20; k++ {
					if e := d.WriteFloatRef(ref, int64(k+1), float64(i*100+j*20+k)); e != nil {
						t.Error(e)
						return
					}
					v, ok, e := d.QueryLatestFloat(name, "v")
					if e != nil || !ok || v.V != float64(i*100+j*20+k) {
						t.Error(v, ok, e)
						return
					}
					if k%5 == 0 {
						if e = d.Sync(); e != nil {
							t.Error(e)
							return
						}
					}
					if s.Resources().CachedFrameBytes > 4096 {
						t.Error("cache over limit")
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables <= 2 && r.Evictions > 0 })
	checkResource(t, s.Close())
	s, e = OpenStore(dir, opts)
	checkResource(t, e)
	defer s.Close()
	for i := 0; i < 2; i++ {
		d, e := s.Database(fmt.Sprint(i))
		checkResource(t, e)
		for j := 0; j < 3; j++ {
			got, e := d.QueryFloat(fmt.Sprint(j), "v", 0, 30)
			checkResource(t, e)
			if len(got) != 20 {
				t.Fatal(len(got))
			}
			for k, v := range got {
				if v.V != float64(i*100+j*20+k) {
					t.Fatal(i, j, k, v)
				}
			}
		}
	}
}

func TestResourceCrash(t *testing.T) {
	const env = "QV2_EVICT_CRASH"
	opts := Options{MaxResidentTables: 1}
	if dir := os.Getenv(env); dir != "" {
		s, e := OpenStore(dir, opts)
		checkResource(t, e)
		d, e := s.CreateDatabase("d")
		checkResource(t, e)
		checkResource(t, d.CreateFloatTable("a", 0))
		checkResource(t, d.WriteFloat("a", "x", 1, 2))
		checkResource(t, d.CreateFloatTable("b", 0))
		awaitResources(t, s, func(r StoreResources) bool { return r.Evictions > 0 })
		checkResource(t, d.WriteFloat("b", "x", 1, 4))
		checkResource(t, d.Sync())
		os.Exit(29)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestResourceCrash$", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), env+"="+dir)
	out, err := cmd.CombinedOutput()
	var child *exec.ExitError
	if !errors.As(err, &child) || child.ExitCode() != 29 {
		t.Fatalf("%v %s", err, out)
	}
	s, e := OpenStore(dir, opts)
	checkResource(t, e)
	defer s.Close()
	d, e := s.Database("d")
	checkResource(t, e)
	for name, v := range map[string]float64{"a": 2, "b": 4} {
		got, ok, e := d.QueryLatestFloat(name, "x")
		if e != nil || !ok || got.V != v {
			t.Fatal(name, got, ok, e)
		}
	}
}

func TestResourceActiveMemory(t *testing.T) {
	s, e := OpenStore(t.TempDir(), Options{StoreMemtableBytes: 1, FlushInterval: -1})
	checkResource(t, e)
	defer s.Close()
	for _, name := range []string{"x", "y"} {
		d, e := s.CreateDatabase(name)
		checkResource(t, e)
		checkResource(t, d.CreateStringTable("logs"))
		checkResource(t, d.WriteString("logs", "sensor", 5, "test"))
		checkResource(t, d.Sync())
		awaitResources(t, s, func(r StoreResources) bool { return r.ActiveChargeBytes == 0 })
		st, e := d.Stats("logs")
		checkResource(t, e)
		if st.Seals.StorePressure != 1 {
			t.Fatalf("seals %+v", st.Seals)
		}
		v, ok, e := d.QueryLatestString("logs", "sensor")
		if e != nil || !ok || v.V != "test" {
			t.Fatal(v, ok, e)
		}
	}
	if r := s.Resources(); r.ResidentTables != 2 || r.Evictions != 0 {
		t.Fatal(r)
	}
}

func TestResourceClosedHandleRelease(t *testing.T) {
	s, e := OpenStore(t.TempDir(), Options{})
	checkResource(t, e)
	defer s.Close()
	d, e := s.CreateDatabase("x")
	checkResource(t, e)
	checkResource(t, d.CreateFloatTable("v", 0))
	ref, e := d.PrepareTag("v", "m")
	checkResource(t, e)
	checkResource(t, s.CloseDatabase("x"))
	if ref.tbl.direct.Load() != nil {
		t.Fatal("closed database handle retains table")
	}
}

func TestResourceSyncNotUserActivity(t *testing.T) {
	s, e := OpenStore(t.TempDir(), Options{TableIdleTimeout: time.Hour})
	checkResource(t, e)
	defer s.Close()
	d, e := s.CreateDatabase("d")
	checkResource(t, e)
	checkResource(t, d.CreateBoolTable("f"))
	tb, e := d.table("f", BoolKind)
	checkResource(t, e)
	tb.use.last.Store(-1)
	before := tb.use.last.Load()
	checkResource(t, d.Sync())
	if before != tb.use.last.Load() {
		t.Fatal("database sync kept cold table hot")
	}
}

func TestResourceCombinedCharge(t *testing.T) {
	const target = 48 << 10
	s, e := OpenStore(t.TempDir(), Options{StoreMemtableBytes: target, FlushInterval: -1})
	checkResource(t, e)
	defer s.Close()
	body := string(make([]byte, 32<<10))
	var ds [2]*Database
	for i := range ds {
		d, e := s.CreateDatabase(fmt.Sprint(i))
		checkResource(t, e)
		ds[i] = d
		checkResource(t, d.CreateStringTable("t"))
		checkResource(t, d.WriteString("t", "a", 1, body))
		checkResource(t, d.Sync())
		if i == 0 {
			if n := s.Resources().ActiveChargeBytes; n < 32<<10 || n > target {
				t.Fatal(n)
			}
		}
	}
	awaitResources(t, s, func(r StoreResources) bool { return r.ActiveChargeBytes > 0 && r.ActiveChargeBytes <= target })
	var seals uint64
	for _, d := range ds {
		st, e := d.Stats("t")
		checkResource(t, e)
		seals += st.Seals.StorePressure
		v, ok, e := d.QueryLatestString("t", "a")
		if e != nil || !ok || v.V != body {
			t.Fatal(ok, e)
		}
	}
	if seals != 1 {
		t.Fatal(seals)
	}
}

func TestResourceCloseDuringEviction(t *testing.T) {
	s, e := OpenStore(t.TempDir(), Options{MaxResidentTables: 1})
	checkResource(t, e)
	defer s.Close()
	d, e := s.CreateDatabase("d")
	checkResource(t, e)
	checkResource(t, d.CreateIntTable("a"))
	tb, e := d.resolveExistingTable("a")
	checkResource(t, e)
	held, entered := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	tb.CommitHook = func(step CommitStep) error {
		if step == StepManifestCommitted {
			close(entered)
			<-held
		}
		return nil
	}
	checkResource(t, d.WriteInt("a", "v", 1, 11))
	tb.unpin()
	checkResource(t, d.CreateIntTable("b"))
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no commit")
	}
	done := make(chan error, 1)
	go func() { done <- s.CloseDatabase("d") }()
	awaitResources(t, s, func(r StoreResources) bool { return d.closedFlag.Load() })
	select {
	case <-done:
		t.Fatal("closed before eviction")
	default:
	}
	release()
	select {
	case e = <-done:
		checkResource(t, e)
	case <-time.After(10 * time.Second):
		t.Fatal("close stalled")
	}
	d, e = s.Database("d")
	checkResource(t, e)
	v, ok, e := d.QueryLatestInt("a", "v")
	if e != nil || !ok || v.V != 11 {
		t.Fatal(v, ok, e)
	}
}

// 在冷表回收切换清单的两侧杀掉整个进程。同库热表和另一库只有同步 WAL。
func TestResourceCrashDuringRetirement(t *testing.T) {
	const key = "QV2_RETIRE_ROOT"
	opts := Options{MaxResidentTables: 3, FlushInterval: -1}
	if dir := os.Getenv(key); dir != "" {
		s, e := OpenStore(dir, opts)
		checkResource(t, e)
		a, e := s.CreateDatabase("a")
		checkResource(t, e)
		b, e := s.CreateDatabase("b")
		checkResource(t, e)
		for i, d := range []*Database{a, a, b} {
			name := fmt.Sprint(i)
			checkResource(t, d.CreateFloatTable(name, 0))
			tb, e := d.resolveExistingTable(name)
			checkResource(t, e)
			if i == 0 {
				tb.CommitHook = func(step CommitStep) error {
					if fmt.Sprint(step) == os.Getenv("QV2_RETIRE_STEP") {
						os.Exit(37)
					}
					return nil
				}
				tb.unpin()
			} else {
				defer tb.unpin()
			}
			for j := 1; j <= 32; j++ {
				checkResource(t, d.WriteFloat(name, "v", int64(j), float64(i*100+j)))
			}
		}
		checkResource(t, a.Sync())
		checkResource(t, b.Sync())
		// 避免低分辨率时钟下新旧表同龄。
		cold, e := a.table("0", FloatKind)
		checkResource(t, e)
		cold.use.last.Store(-1)
		checkResource(t, b.CreateFloatTable("pressure", 0))
		<-time.After(10 * time.Second)
		t.Fatal("retirement did not reach hook")
	}
	for _, step := range []CommitStep{StepPartsRenamed, StepManifestCommitted} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestResourceCrashDuringRetirement$", "-test.timeout=30s")
			cmd.Env = append(os.Environ(), key+"="+dir, fmt.Sprintf("QV2_RETIRE_STEP=%d", step))
			out, err := cmd.CombinedOutput()
			var child *exec.ExitError
			if !errors.As(err, &child) || child.ExitCode() != 37 {
				t.Fatalf("%v %s", err, out)
			}
			for pass := 0; pass < 2; pass++ {
				s, e := OpenStore(dir, opts)
				checkResource(t, e)
				for i, dbName := range []string{"a", "a", "b"} {
					d, e := s.Database(dbName)
					checkResource(t, e)
					name := fmt.Sprint(i)
					rows, e := d.QueryFloat(name, "v", 0, 100)
					checkResource(t, e)
					if len(rows) != 32+pass {
						t.Fatal(pass, i, len(rows))
					}
					for j, p := range rows {
						if p.Tms != int64(j+1) || p.V != float64(i*100+j+1) {
							t.Fatal(pass, i, j, p)
						}
					}
					if pass == 0 {
						checkResource(t, d.WriteFloat(name, "v", 33, float64(i*100+33)))
					}
				}
				checkResource(t, s.Close())
				if tmp, _, _, _ := layout(dir); len(tmp) > 0 {
					t.Fatal(tmp)
				}
			}
		})
	}
}
