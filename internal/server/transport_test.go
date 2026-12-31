package server

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

type barrierDB struct {
	entered chan struct{}
	release chan error
}

func (b *barrierDB) Sync() error { b.entered <- struct{}{}; return <-b.release }
func TestSyncRounds(t *testing.T) {
	var g syncGroup
	db := &barrierDB{entered: make(chan struct{}, 2), release: make(chan error)}
	first := make(chan error, 1)
	go func() { first <- g.wait(db) }()
	<-db.entered
	later := make(chan error, 8)
	for range 8 {
		go func() { later <- g.wait(db) }()
	}
	deadline := time.Now().Add(3 * time.Second)
	for g.requests.Load() != 9 {
		if time.Now().After(deadline) {
			t.Fatal("not admitted")
		}
		time.Sleep(time.Millisecond)
	}
	other := &barrierDB{entered: make(chan struct{}, 1), release: make(chan error, 1)}
	other.release <- nil
	if g.wait(other) != nil {
		t.Fatal("unrelated database")
	}
	db.release <- nil
	if <-first != nil {
		t.Fatal("first")
	}
	<-db.entered
	select {
	case <-later:
		t.Fatal("premature receipt")
	default:
	}
	fault := errors.New("disk")
	db.release <- fault
	for range 8 {
		if <-later != fault {
			t.Fatal("missing failure")
		}
	}
	if g.rounds.Load() != 3 || len(g.active) != 0 {
		t.Fatal("round leak")
	}
}

func sdkOptions(t *testing.T, h http.Handler) client.Options {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	p := localapi.Profile{DB: "main", Table: "a", Kind: "float", Port: uint16(srv.Listener.Addr().(*net.TCPAddr).Port), AdminPort: 1, KeyID: localapi.NewKeyID(), Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))}
	raw, _ := json.Marshal(p)
	path := filepath.Join(t.TempDir(), "client.json")
	if e := os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	return client.Options{Profile: path, Token: "token"}
}
func TestSDKTransport(t *testing.T) {
	f := fixtureFor(t)
	f.person("pump")
	grant := response{"username": "pump", "db": "main", "table": "a", "action": "both"}
	f.manage("POST grants", grant, 200)
	h := f.s.Handler(false)
	var mu sync.Mutex
	var addr string
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.ProtoMajor != 2 || addr != "" && addr != r.RemoteAddr {
			t.Error("connection not reused", r.Proto)
		}
		addr = r.RemoteAddr
		mu.Unlock()
		h.ServeHTTP(w, r)
	}))
	o.Token = ""
	o.Username = "pump"
	o.Password = pass
	ctx := context.Background()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	table := client.Table{DB: "main", Name: "a", Kind: "float"}
	w, e := c.NewWriter(table, client.WriterOptions{BatchRows: 1024, FlushInterval: time.Minute})
	if e != nil {
		t.Fatal(e)
	}
	for i := range 5100 {
		a := []client.Point{{Time: int64(i), Tag: "x", Bits: uint64(i)}}
		if e = w.Append(ctx, a); e != nil {
			t.Fatal(e)
		}
		a[0].Tag = "bad"
	}
	if e = w.Flush(ctx); e != nil || w.Confirmed() != 5100 {
		t.Fatal(e, w.Confirmed())
	}
	if e = w.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if e = w.Append(ctx, []client.Point{client.Float("x", 1, 0)}); !errors.Is(e, client.ErrClosed) {
		t.Fatal(e)
	}
	if f.s.commits.requests.Load() != 5 {
		t.Fatal("wrong batch count")
	}
	const special = 0x7ff8000000000021
	if e = c.Write(ctx, table, []client.Point{{Tag: "x", Time: 3, Bits: special}}); e != nil {
		t.Fatal(e)
	}
	n, blocks := 1, 0
	e = c.Scan(ctx, table, "x", 1, 5100, func(b []client.Point) error {
		blocks++
		for _, p := range b {
			want := uint64(n)
			if n == 3 {
				want = special
			}
			if p.Time != int64(n) || p.Bits != want {
				t.Fatalf("at %d got %+v", n, p)
			}
			n++
		}
		return nil
	})
	if e != nil || blocks != 3 || n != 5100 {
		t.Fatal(e, n, blocks)
	}
	latest, e := c.Latest(ctx, table, []string{"x", "missing"})
	if e != nil || latest[0].Time.UnixNano() != 5099 || latest[1].Status != "not_found" {
		t.Fatal(e, latest)
	}
	page, e := c.Query(ctx, table, client.Query{Tag: "x", Start: 0, End: 10, Op: "window", Fn: "count", Every: "5ns"})
	if e != nil || len(page.Rows) != 2 {
		t.Fatal(e, page)
	}
	page, e = c.SQL(ctx, "main", "SELECT COUNT(*) FROM a WHERE tag=$tag AND time >= '0' AND time < '10'", map[string]any{"tag": "x"}, client.Paging{})
	if e != nil || len(page.Rows) != 1 || string(page.Rows[0][0]) != `"10"` {
		t.Fatal(e, page)
	}
	if e = c.Write(ctx, table, []client.Point{client.Int("x", 1, 2)}); !errors.Is(e, client.ErrInvalid) {
		t.Fatal(e)
	}
	check403 := func(e error) {
		t.Helper()
		var problem *client.Error
		if !errors.As(e, &problem) || problem.Status != 403 || errors.Is(e, client.ErrUnknown) {
			t.Fatal("not rejected", e)
		}
	}
	other := table
	other.Name = "b"
	check403(c.Write(ctx, other, []client.Point{client.Float("x", 1, 1)}))
	f.manage("DELETE grants", grant, 200)
	_, e = c.Latest(ctx, table, []string{"x"})
	check403(e)
	check403(c.Scan(ctx, table, "x", 1, 5100, func([]client.Point) error { return nil }))
	check403(c.Write(ctx, table, []client.Point{client.Float("x", 1, 1)}))
}

func TestSDKInterrupted(t *testing.T) {
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", wire.Media)
		_, _ = w.Write([]byte{0, 0, 0, 0})
	}))
	ctx := context.Background()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	table := client.Table{DB: "main", Name: "a", Kind: "int"}
	if e = c.Scan(ctx, table, "x", 0, 5, func([]client.Point) error { return nil }); !errors.Is(e, client.ErrIncomplete) {
		t.Fatal(e)
	}
	w, e := c.NewWriter(table, client.WriterOptions{FlushInterval: time.Millisecond})
	if e != nil {
		t.Fatal(e)
	}
	if e = w.Append(ctx, []client.Point{client.Int("x", 1, -1)}); e != nil {
		t.Fatal(e)
	}
	if e = w.Flush(ctx); !errors.Is(e, client.ErrUnknown) {
		t.Fatal(e)
	}
	if e = w.Close(ctx); !errors.Is(e, client.ErrUnknown) || w.Confirmed() != 0 {
		t.Fatal(e)
	}
}

type hookedRecorder struct {
	*httptest.ResponseRecorder
	first func()
}

func (w *hookedRecorder) Flush() {
	w.ResponseRecorder.Flush()
	if w.first != nil {
		fn := w.first
		w.first = nil
		fn()
	}
}

func TestStreamRevocationAndStall(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("meter")
	g := response{"username": "meter", "db": "main", "table": "a", "action": "both"}
	f.manage("POST grants", g, 200)
	h := f.s.Handler(false)
	request := func(path, media string, body []byte, w http.ResponseWriter) {
		r := httptest.NewRequest("POST", "/api/v2/"+path, strings.NewReader(string(body)))
		r.Header.Set("Content-Type", media)
		r.Header.Set("Authorization", "Bearer "+token)
		h.ServeHTTP(w, r)
	}
	for batch := range 3 {
		rows := make([]wire.Row, 4096)
		for i := range rows {
			rows[i] = wire.Row{Time: int64(batch*4096 + i), Tag: "x"}
		}
		b, e := wire.Encode(nil, wire.Batch{DB: "main", Table: "a", Kind: "float", Rows: rows})
		if e != nil {
			t.Fatal(e)
		}
		w := httptest.NewRecorder()
		request("batches", wire.Media, b, w)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body)
		}
	}
	scan := []byte(`{"db":"main","table":"a","tag":"x","start":"0","end":"12288"}`)
	t.Run("short query while both streams are busy", func(t *testing.T) {
		for range cap(f.s.scans) {
			f.s.scans <- struct{}{}
			defer func() { <-f.s.scans }()
		}
		short := []byte(strings.Replace(string(scan), "12288", "2048", 1))
		check := func(body []byte, status int) {
			t.Helper()
			w := httptest.NewRecorder()
			request("scan", "application/json", body, w)
			if w.Code != status {
				t.Fatalf("got %d want %d", w.Code, status)
			}
			data := w.Body.Bytes()
			if status == 200 {
				if len(data) < 24 || len(data) != 24+int(binary.LittleEndian.Uint32(data)) || binary.LittleEndian.Uint32(data[len(data)-12:]) != 0 || binary.LittleEndian.Uint64(data[len(data)-8:]) != 2048 {
					t.Fatal("missing block or terminal record")
				}
			} else if !json.Valid(data) {
				t.Fatal("partial response")
			}
		}
		check(short, 200)
		check([]byte(strings.Replace(string(scan), "12288", "2049", 1)), 429)
		check(scan, 429)
		if len(f.s.querySlots) != 0 {
			t.Fatal("leaked query permit")
		}
		for range cap(f.s.querySlots) {
			f.s.querySlots <- struct{}{}
			defer func() { <-f.s.querySlots }()
		}
		check(short, 429)
	})
	for _, revoke := range []bool{false, true} {
		w := &hookedRecorder{httptest.NewRecorder(), func() {
			if revoke {
				f.manage("DELETE grants", g, 200)
			} else {
				// The producer starts its timeout only once the next block
				// is encoded and the queue is full. Wait for that timeout,
				// independent of scheduling and race instrumentation.
				deadline := time.Now().Add(10 * time.Second)
				for f.s.obs.stalls.Load() == 0 {
					if time.Now().After(deadline) {
						t.Fatal("blocked scan did not time out")
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}}
		request("scan", "application/json", scan, w)
		data := w.Body.Bytes()
		if w.Code != 200 || len(data) < 12 || len(f.s.scans) != 0 {
			t.Fatal(w.Code, len(data))
		}
		n := 0
		for len(data) > 0 {
			size := int(binary.LittleEndian.Uint32(data))
			if size == 0 {
				t.Fatalf("unexpected complete stream (revoke=%t, blocks=%d)", revoke, n)
			}
			data = data[12+size:]
			n++
		}
		if revoke && n != 1 || !revoke && n != 2 {
			t.Fatal("unbounded data", n)
		}
	}
}

func TestWriterBackpressureClose(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var count atomic.Int32
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/stream" {
			w.WriteHeader(404)
			return
		}
		if count.Add(1) == 1 {
			close(entered)
			<-release
		}
		w.Header().Set("X-Request-ID", "test")
		_, _ = w.Write([]byte(`{"written":1,"outcome":"durable","request_id":"test"}`))
	}))
	ctx := context.Background()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	w, e := c.NewWriter(client.Table{DB: "db", Name: "a", Kind: "bool"}, client.WriterOptions{BatchRows: 1})
	if e != nil {
		t.Fatal(e)
	}
	a := []client.Point{client.Bool("x", 1, true)}
	if e = w.Append(ctx, a); e != nil {
		t.Fatal(e)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("timer")
	}
	var wg sync.WaitGroup
	for range 4 {
		if e = w.Append(ctx, a); e != nil {
			close(release)
			t.Fatal(e)
		}
	}
	wait, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	e = w.Append(wait, a)
	close(release)
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Error("no backpressure", e)
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if e := w.Close(ctx); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if count.Load() != 5 || w.Confirmed() != 5 {
		t.Fatal(count.Load(), w.Confirmed())
	}
}

func TestSDKScalarTables(t *testing.T) {
	f := fixtureFor(t)
	o := sdkOptions(t, f.s.Handler(false))
	o.Token = f.person("testdata")
	ctx := context.Background()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	for _, pt := range []client.Point{client.Int("x", 0, -1<<63), client.Bool("x", 0, true), client.String("x", 0, strings.Repeat("u", wire.MaxText))} {
		tbl := client.Table{DB: "main", Name: "v" + pt.Kind, Kind: pt.Kind}
		f.req(true, f.admin, "POST tables", response{"db": "main", "table": tbl.Name, "kind": pt.Kind}, 200)
		f.manage("POST grants", response{"username": "testdata", "db": "main", "table": tbl.Name, "action": "both"}, 200)
		if e = c.Write(ctx, tbl, []client.Point{pt}); e != nil {
			t.Fatal(e)
		}
		items, err := c.Latest(ctx, tbl, []string{"x"})
		want, _ := json.Marshal((wire.LatestValue{Bits: pt.Bits, Text: pt.Text}).JSONValue(pt.Kind))
		if err != nil || len(items) != 1 || items[0].Time.UnixNano() != 0 || string(items[0].Value) != string(want) {
			t.Fatal(pt.Kind, err)
		}
		called := false
		e = c.Scan(ctx, tbl, "x", 0, 1, func(rows []client.Point) error {
			if len(rows) != 1 || rows[0] != pt {
				t.Error("value mismatch", pt.Kind)
			}
			called = true
			return nil
		})
		if e != nil || !called {
			t.Fatal(e)
		}
		end := errors.New("stop")
		if e = c.Scan(ctx, tbl, "x", 0, 1, func([]client.Point) error { return end }); !errors.Is(e, end) {
			t.Fatal(e)
		}
	}
}

// The child exits without Store.Close, leaving only what was durable when
// each writer returned. The parent reopens and verifies every series.
func TestSDKRecovery(t *testing.T) {
	home := os.Getenv("QV_TEST_SDK_CHILD_DIR")
	child := home != ""
	if !child {
		home = t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^TestSDKRecovery$", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), "QV_TEST_SDK_CHILD_DIR="+home)
		if output, e := cmd.CombinedOutput(); e != nil {
			t.Fatalf("%v %s", e, output)
		}
	}
	store, e := tsdb.OpenStore(filepath.Join(home, "data"), tsdb.Options{})
	if e != nil {
		t.Fatal(e)
	}
	if !child {
		t.Cleanup(func() {
			if e := store.Close(); e != nil {
				t.Error(e)
			}
		})
	}
	h, e := testHandler(store, home, localapi.Profile{DB: "d", Table: "t", Kind: "float"}, "token", child)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	c, e := client.Open(ctx, sdkOptions(t, h))
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	table := client.Table{DB: "d", Name: "t", Kind: "float"}
	const size = 8192
	var wg sync.WaitGroup
	for k := range 4 {
		tag := strconv.Itoa(k)
		if child {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w, e := c.NewWriter(table, client.WriterOptions{BatchRows: 1024})
				if e != nil {
					t.Error(e)
					return
				}
				pts := make([]client.Point, 128)
				for start := 0; start < size; start += len(pts) {
					for i := range pts {
						pts[i] = client.Float(tag, int64(start+i), float64(k*size+start+i))
					}
					if e = w.Append(ctx, pts); e != nil {
						t.Error(e)
						return
					}
				}
				if e = w.Close(ctx); e != nil || w.Confirmed() != size {
					t.Error(e, w.Confirmed())
				}
			}()
			continue
		}
		n := 0
		e = c.Scan(ctx, table, tag, 0, size, func(pts []client.Point) error {
			for _, pt := range pts {
				if pt != client.Float(tag, int64(n), float64(k*size+n)) {
					return errors.New("recovery mismatch")
				}
				n++
			}
			return nil
		})
		if e != nil || n != size {
			t.Fatal(e, n)
		}
	}
	wg.Wait()
}

// A full WAL wait queue must not make a latest read fail before it even
// reaches the engine. Saturating latest reads must also leave writes usable.
func TestLatestAdmissionIsolation(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("operator")
	f.manage("POST grants", response{"username": "operator", "db": "main", "table": "a", "action": "both"}, 200)
	for range cap(f.s.dataSlots) {
		f.s.dataSlots <- struct{}{}
	}
	f.req(false, token, "POST write", response{}, 429)
	f.req(false, token, "POST latest", response{"db": "main", "table": "a", "tags": []string{"x"}}, 200)

	for range cap(f.s.dataSlots) {
		<-f.s.dataSlots
	}
	for range cap(f.s.latestSlots) {
		f.s.latestSlots <- struct{}{}
	}
	f.req(false, token, "POST latest", response{}, 429)
	f.req(false, token, "POST write", response{"db": "main", "table": "a", "points": []any{response{"tag": "x", "time": "1", "value": 1}}}, 200)
}

func TestWriteBurstWaitsBeforeBody(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("burst")
	f.manage("POST grants", response{"username": "burst", "db": "main", "table": "a", "action": "insert"}, 200)
	for range cap(f.s.dataSlots) {
		f.s.dataSlots <- struct{}{}
	}
	h := f.s.Handler(false)
	req := httptest.NewRequest("POST", "/api/v2/write", strings.NewReader(`{"db":"main","table":"a","points":[{"tag":"x","time":"1","value":1}]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { defer close(done); h.ServeHTTP(w, req) }()
	select {
	case <-done:
		t.Fatalf("burst refused immediately %d", w.Code)
	case <-time.After(20 * time.Millisecond):
	}
	<-f.s.dataSlots
	<-done
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
}

func TestWriteQueueBoundAndCancel(t *testing.T) {
	s := &Server{dataSlots: make(chan struct{}, 1), writeQueue: make(chan struct{}, 1)}
	s.dataSlots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan bool, 1)
	go func() { result <- s.admit(ctx, s.dataSlots) }()
	end := time.Now().Add(time.Second)
	for len(s.writeQueue) == 0 {
		if time.Now().After(end) {
			t.Fatal("no waiter")
		}
		time.Sleep(time.Millisecond)
	}
	if s.admit(context.Background(), s.dataSlots) {
		t.Fatal("unbounded queue")
	}
	cancel()
	if <-result || len(s.writeQueue) != 0 || len(s.dataSlots) != 1 {
		t.Fatal("cancel leaked slot")
	}
}

// Saturate the confirmation path for a single table without holding the WAL.
// A different table in the same database must be able to finish its round.
func TestSyncGroupTableIsolation(t *testing.T) {
	store, err := tsdb.OpenStore(t.TempDir(), tsdb.Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	db, err := store.CreateDatabase("d")
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"a", "b"} {
		if err := db.CreateFloatTable(table, 0); err != nil {
			t.Fatal(err)
		}
	}
	var g syncGroup
	a := tableSync{db, "a", &g.publishNS}
	blocked := &syncRound{done: make(chan struct{})}
	g.active = map[syncSource]*syncRound{a: blocked}
	if err := db.WriteFloat("b", "x", 1, 2); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- g.confirm(db, "b") }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waited for unrelated table")
	}
	if len(g.active) != 1 || g.active[a] != blocked || blocked.next != nil {
		t.Fatal("incorrect table grouping")
	}
	stats, err := db.Stats("b")
	if err != nil || stats.Write.WALSyncedLSN == 0 || stats.Write.UnpublishedRows != 0 {
		t.Fatal(err, stats.Write)
	}
}

func TestWriteAdmissionDuringSync(t *testing.T) {
	for _, ioFailure := range []bool{false, true} {
		t.Run(strconv.FormatBool(ioFailure), func(t *testing.T) { testReceiptFailure(t, ioFailure) })
	}
}
func testReceiptFailure(t *testing.T, ioFailure bool) {
	f := fixtureFor(t)
	token := f.person("pipeline")
	f.manage("POST grants", response{"username": "pipeline", "db": "main", "table": "a", "action": "both"}, 200)
	s := f.s
	if err := s.Configure(Limits{IdleSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	db, err := s.store.Database("main")
	if err != nil {
		t.Fatal(err)
	}
	s.dataSlots = make(chan struct{}, 1)
	s.writeInFlight = make(chan struct{}, 2)
	g := &s.commits
	key := tableSync{db, "a", &g.publishNS}
	head := &syncRound{done: make(chan struct{})}
	g.active = map[syncSource]*syncRound{key: head}
	h := s.Handler(false)
	result := make(chan int, 2)
	send := func() {
		req := httptest.NewRequest("POST", "/api/v2/write", strings.NewReader(`{"db":"main","table":"a","points":[{"tag":"x","time":"1","value":1}]}`))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		result <- w.Code
	}
	// Neither handler may finish until the shared receipt, but both
	// must reach the confirmation queue with just one processing slot.
	for i := uint64(1); i <= 2; i++ {
		go send()
		end := time.Now().Add(3 * time.Second)
		for g.requests.Load() != i {
			select {
			case code := <-result:
				t.Fatalf("unexpected response %d", code)
			default:
			}
			if time.Now().After(end) {
				t.Fatal("processing blocked on receipt")
			}
			time.Sleep(time.Millisecond)
		}
	}
	if len(s.dataSlots) != 0 || len(s.writeInFlight) != 2 {
		t.Fatal("slot accounting")
	}
	f.req(false, token, "POST write", response{}, 429)
	if err := s.ReapIdle(time.Now().Add(time.Hour)); err != nil || s.store.Resources().OpenDatabases != 1 {
		t.Fatal("reaped outstanding WAL wait", err)
	}
	m := f.req(true, f.admin, "GET metrics", nil, 200)
	if m["sync_pending_points"] != float64(2) || m["sync_pending"] != float64(2) {
		t.Fatal(m)
	}
	g.mu.Lock()
	next := head.next
	delete(g.active, key)
	next.err = errors.New("failed receipt")
	if ioFailure {
		next.err = &os.PathError{Op: "write", Path: "WAL", Err: next.err}
	}
	close(next.done)
	g.mu.Unlock()
	for range 2 {
		if code := <-result; code != 503 {
			t.Fatal(code)
		}
	}
	if len(s.dataSlots)+len(s.writeInFlight)+len(s.writeQueue) != 0 {
		t.Fatal("leaked permit")
	}
	if s.obs.waitingRows.Load() != 0 || s.obs.unknown.Load() != 2 {
		t.Fatal("leaked or missing confirmation accounting")
	}
	s.Serving(time.Now().Add(time.Hour))
	s.SetStorage(1<<30, false)
	if ioFailure {
		w := httptest.NewRecorder()
		s.Handler(true).ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != 503 {
			t.Fatalf("unhealthy WAL reported ready: %d", w.Code)
		}
		m := f.req(true, f.admin, "GET metrics", nil, 200)
		dbs := m["recovery_required"].([]any)
		if len(dbs) != 1 || dbs[0] != "main" {
			t.Fatal(dbs)
		}
		f.req(false, token, "POST sql", response{"db": "main", "mode": "write", "sql": "INSERT INTO a(tag,time,value) VALUES ('x','2',1)"}, 503)
		f.req(true, f.admin, "POST tables", response{"db": "main", "table": "unavailable", "kind": "float"}, 503)
		send()
		if code := <-result; code != 503 || g.requests.Load() != 2 {
			t.Fatal(code, g.requests.Load())
		}
		f.req(true, f.admin, "POST databases", response{"db": "healthy"}, 200)
		f.req(true, f.admin, "POST tables", response{"db": "healthy", "table": "a", "kind": "float"}, 200)
		f.manage("POST grants", response{"username": "pipeline", "db": "healthy", "table": "a", "action": "both"}, 200)
		f.req(false, token, "POST write", response{"db": "healthy", "table": "a", "points": []any{response{"tag": "x", "time": "1", "value": 1}}}, 200)
		return
	}
	send()
	if code := <-result; code != 200 {
		t.Fatal(code)
	}
}
