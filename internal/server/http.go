package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Owned by a single handler. Return the processing slot once, even on
// early errors. SQL keeps its independent query slot throughout.
type requestPermit struct {
	slots    chan struct{}
	accepted http.ResponseWriter
}

func (p *requestPermit) release() {
	if p != nil && p.slots != nil {
		<-p.slots
		p.slots = nil
	}
}

type response = map[string]any
type pending struct {
	status int
	data   response
}
type reply struct {
	trace    *requestTrace
	buffered *pending
	w        http.ResponseWriter
	id       string
	audit    *accessHistory
	actor    string
}

func (o reply) send(status int, data response) {
	if o.buffered != nil {
		o.buffered.status = status
		o.buffered.data = data
		return
	}
	if o.trace != nil {
		o.trace.status = status
		m := &o.trace.s.obs
		if status == 401 || status == 403 {
			m.denied.Add(1)
		}
		if code, ok := data["code"].(string); ok {
			switch code {
			case "WRITE_UNKNOWN":
				m.unknown.Add(1)
			case "LOGIN_LIMIT":
				m.throttled.Add(1)
			case "QUERY_TIMEOUT":
				m.queryTimeouts.Add(1)
			case "QUOTA", "QUERY_LIMIT", "QUERY_SPAN":
				m.limited.Add(1)
			}
		}
	}
	if o.audit != nil && (status == 403 || status == 401) {
		code, _ := data["code"].(string)
		o.audit.add(o.id, o.actor, code, status)
	}
	if status == 204 {
		o.w.WriteHeader(status)
		return
	}
	data["request_id"] = o.id
	media := "application/json"
	if status >= 400 {
		media = "application/problem+json"
	}
	o.w.Header().Set("Content-Type", media)
	o.w.WriteHeader(status)
	if err := json.NewEncoder(o.w).Encode(data); err != nil && o.trace != nil {
		o.trace.status = 0
	}
}
func (o reply) fail(status int, code string, reason ...string) {
	outcome := "rejected"
	if code == "WRITE_UNKNOWN" || code == "COMMIT_UNKNOWN" {
		outcome = "unknown"
	}
	if status == 401 {
		o.w.Header().Set("WWW-Authenticate", "Bearer")
	}
	data := response{"type": "about:blank", "status": status, "title": http.StatusText(status), "code": code, "outcome": outcome}
	if len(reason) > 0 && reason[0] != "" {
		data["reason"] = reason[0]
	}
	o.send(status, data)
}

// durable writes the fixed durable receipt without building a map or using
// reflection JSON encoding on the binary write hot path.
func (o reply) durable(n int) {
	if o.trace != nil {
		o.trace.status = 200
	}
	o.w.Header().Set("Content-Type", "application/json")
	o.w.WriteHeader(200)
	b := make([]byte, 0, 96)
	b = append(b, `{"written":`...)
	b = strconv.AppendInt(b, int64(n), 10)
	b = append(b, `,"outcome":"durable","request_id":`...)
	b = strconv.AppendQuote(b, o.id)
	b = append(b, '}', '\n')
	_, _ = o.w.Write(b)
}

func (s *Server) Handler(admin bool) http.Handler {
	prefix := "/api/v2/"
	if admin {
		prefix = "/admin/v2/"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trace := requestTrace{s: s, start: time.Now()}
		if !admin {
			switch r.URL.Path {
			case "/api/v2/write", "/api/v2/batches", "/api/v2/stream":
				trace.kind = classWrite
			case "/api/v2/latest":
				trace.kind = classLatest
			case "/api/v2/query", "/api/v2/sql":
				trace.kind = classQuery
			case "/api/v2/scan":
				trace.kind = classScan
			}
		}

		s.obs.calls[trace.kind].active.Add(1)
		defer trace.finish()
		o := reply{w: w, id: rand.Text(), trace: &trace}
		w.Header().Set("X-Request-ID", o.id)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if admin && r.Method == "GET" && (r.URL.Path == "/livez" || r.URL.Path == "/readyz") {
			if r.URL.Path == "/readyz" && (!s.serving.Load() || s.failed.Load() || s.draining.Load() || s.recovery.Load() != nil || s.storageBlocked.Load() || s.expires.Load() <= time.Now().Unix()) {
				o.fail(503, "NOT_READY")
				return
			}
			w.WriteHeader(204)
			return
		}
		if exp := s.expires.Load(); exp != 0 && time.Now().Unix() >= exp {
			o.fail(503, "CERTIFICATE_EXPIRED")
			return
		}
		if s.draining.Load() {
			o.fail(503, "DRAINING")
			return
		}
		if s.failed.Load() {
			o.fail(503, "SECURITY_UNAVAILABLE")
			return
		}
		if r.Header.Get("Origin") != "" || r.Header.Get("Forwarded") != "" || r.Header.Get("X-Forwarded-For") != "" || r.URL.RawQuery != "" || !strings.HasPrefix(r.URL.Path, prefix) {
			o.fail(403, "FORBIDDEN")
			return
		}
		path := strings.TrimPrefix(r.URL.Path, prefix)
		op := r.Method + " " + path
		pub := op == "POST login" || admin && op == "POST bootstrap" || op == "POST activate"
		hash := ""
		if v := r.Header.Values("Authorization"); len(v) == 1 && strings.HasPrefix(v[0], "Bearer ") && len(v[0]) > 7 {
			hash = digest(v[0][7:])
		}
		streamWrite := !admin && op == "POST stream"
		if !pub && !streamWrite {
			o.audit = &s.access
			who, ok := s.identity(hash, admin)
			if !ok {
				o.fail(401, "UNAUTHORIZED")
				return
			}
			o.actor = who.name
			trace.subject = who.account.ID
			if !trace.user(trace.kind) {
				o.fail(429, "QUOTA")
				return
			}
		}
		if streamWrite {
			if r.ProtoMajor != 2 {
				o.fail(426, "HTTP2_REQUIRED")
				return
			}
			media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || media != wire.StreamMedia || r.Header.Get("Content-Encoding") != "" {
				o.fail(415, "MEDIA")
				return
			}
			s.serveStream(o, r, hash)
			return
		}
		binaryWrite := !admin && op == "POST batches"
		stream := !admin && op == "POST scan"
		binaryQuery := !admin && op == "POST query" && r.Header.Get("Content-Type") == wire.QueryMedia
		data := binaryWrite || !admin && (op == "POST write" || op == "POST latest")
		query := !admin && (op == "POST query" || op == "POST sql")
		slots := s.adminSlots
		if stream {
			slots = s.scans
		}
		if query {
			slots = s.querySlots
		}
		if data {
			slots = s.dataSlots
			if op == "POST latest" {
				slots = s.latestSlots
			}
		}
		// Keep the original total bound across body processing, admission
		// waits, WAL confirmation and response delivery.
		if slots == s.dataSlots {
			select {
			case s.writeInFlight <- struct{}{}:
				defer func() { <-s.writeInFlight }()
			default:
				s.obs.busyInflight.Add(1)
				o.fail(429, "BUSY", "inflight")
				return
			}
		}
		// When both long streams are occupied, borrow at most half of the
		// ordinary query permits. A borrowed permit can never stream a
		// second block or hold an engine snapshot across a network write.
		singleBlock := false
		why := s.admitReason(r.Context(), slots)
		if why != "" && stream && s.admitReason(r.Context(), s.shortScans) == "" {
			defer func() { <-s.shortScans }()
			singleBlock = true
			slots = s.querySlots
			why = s.admitReason(r.Context(), slots)
		}
		if why != "" {
			if r.Context().Err() == nil {
				switch why {
				case "queue_full":
					s.obs.busyQueueFull.Add(1)
				case "queue_timeout":
					s.obs.busyQueueTimeout.Add(1)
				}
				o.fail(429, "BUSY", why)
			}
			return
		}
		permit := requestPermit{slots: slots}
		defer permit.release()
		var b []byte
		binaryLatestHeader := false
		if r.Method != "GET" {
			size := int64(64 << 10)
			if data || binaryQuery {
				size = localapi.MaxBody
			}
			media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			expected := "application/json"
			if op == "POST latest" && media == wire.LatestMedia {
				expected = media
				binaryLatestHeader = true
			}
			if op == "POST query" && media == wire.QueryMedia {
				expected = media
			}
			if binaryWrite {
				expected = wire.Media
			}
			if (err != nil || media != expected) && !(op == "POST logout" && r.ContentLength == 0) || r.Header.Get("Content-Encoding") != "" {
				o.fail(415, "MEDIA")
				return
			}
			body := http.MaxBytesReader(w, r.Body, size)
			if binaryWrite && r.ContentLength > 0 && r.ContentLength <= size {
				b = make([]byte, r.ContentLength)
				if _, err = io.ReadFull(body, b); err == nil {
					var tail [1]byte
					if _, e := io.ReadFull(body, tail[:]); e != io.EOF {
						o.fail(400, "BODY")
						return
					}
				}
			} else {
				b, err = io.ReadAll(body)
			}
			if err != nil {
				var large *http.MaxBytesError
				if errors.As(err, &large) {
					o.fail(413, "TOO_LARGE")
				} else {
					o.fail(400, "BODY")
				}
				return
			}
		}
		if r.Context().Err() != nil {
			return
		}
		if binaryWrite {
			s.binaryWrite(o, r, hash, b, &permit)
			return
		}
		if binaryLatestHeader {
			s.binaryLatest(o, r, hash, b)
			return
		}
		if binaryQuery {
			s.queryBinary(o, r, hash, b)
			return
		}
		if stream {
			s.scan(o, r, hash, b, singleBlock)
			return
		}
		if op == "POST sql" {
			if !strictJSON(b) {
				o.fail(400, "INVALID_SQL")
				return
			}
			mapped, body, err := catalogSQL(b, admin)
			if err != nil {
				o.fail(400, "INVALID_SQL")
				return
			}
			if mapped == "SHOW series" {
				s.series(o, hash, body)
				return
			}
			if mapped != "" {
				op = mapped
				b = body
				query = false
			}
		}
		if query {
			s.query(o, r, hash, b, path == "sql")
			return
		}
		if data {
			s.data(o, r, hash, b, path == "write", &permit)
			return
		}
		if op == "POST logout" && len(b) == 0 {
			b = []byte("{}")
		}
		if r.Method == "GET" {
			b = []byte("{}")
		}
		if !strictJSON(b) {
			o.fail(400, "INVALID_JSON")
			return
		}
		if pub || op == "POST password" {
			var result pending
			buffered := o
			buffered.buffered = &result
			s.credentials(buffered, admin, op, hash, b)
			o.send(result.status, result.data)
			return
		}
		who, ok := s.identity(hash, admin)
		if !ok {
			o.fail(401, "UNAUTHORIZED")
			return
		}
		if admin && s.monitorAction(o, r, op, hash, b) {
			return
		}
		switch op {
		case "GET me":
			o.send(200, response{"username": who.name, "kind": who.account.Kind, "id": who.account.ID})
		case "POST logout":
			if who.key != nil {
				o.fail(403, "FORBIDDEN")
				return
			}
			s.mu.Lock()
			delete(s.sessions, hash)
			s.mu.Unlock()
			o.send(204, nil)
		default:
			if !admin && op != "GET databases" && op != "POST list-tables" && op != "POST describe" {
				o.fail(403, "FORBIDDEN")
				return
			}
			var result pending
			buffered := o
			buffered.buffered = &result
			before := s.current.Load()
			s.control(buffered, admin, op, hash, b)
			if !admin && result.status == 200 {
				if _, valid := s.identity(hash, false); !valid || before != s.current.Load() {
					o.fail(403, "FORBIDDEN")
					return
				}
			}
			o.send(result.status, result.data)
		}
	})
}

// A separate, bounded parser for infrequent control requests. encoding/json
// alone accepts duplicate keys and case aliases in struct fields.
func strictJSON(b []byte) bool {
	if !validText(b) || !json.Valid(b) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var walk func(int) bool
	walk = func(depth int) bool {
		if depth > 16 {
			return false
		}
		t, err := d.Token()
		if err != nil || t == nil {
			return false
		}
		if t != json.Delim('{') && t != json.Delim('[') {
			return depth > 0
		}
		if depth == 0 && t != json.Delim('{') {
			return false
		}
		keys := map[string]bool{}
		for d.More() {
			if t == json.Delim('{') {
				k, e := d.Token()
				key, ok := k.(string)
				if e != nil || !ok || strings.ToLower(key) != key || keys[key] {
					return false
				}
				keys[key] = true
			}
			if !walk(depth + 1) {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	}
	return walk(0)
}
func parse(b []byte, dst any) bool {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	return d.Decode(dst) == nil
}

// Only writes may wait for admission. Keep one wave of pending requests,
// before reading/decoding the body. The handler rechecks authorization after
// admission. Longer stalls are reported as explicit pre-write rejection.
func (s *Server) admit(ctx context.Context, slots chan struct{}) bool {
	return s.admitReason(ctx, slots) == ""
}

// admitReason returns "" when admitted, or the specific refusal reason.
func (s *Server) admitReason(ctx context.Context, slots chan struct{}) string {
	select {
	case slots <- struct{}{}:
		return ""
	default:
	}
	if slots != s.dataSlots {
		return "queue_full"
	}
	select {
	case s.writeQueue <- struct{}{}:
	default:
		return "queue_full"
	}
	defer func() { <-s.writeQueue }()
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case slots <- struct{}{}:
		return ""
	case <-ctx.Done():
		return "cancelled"
	case <-timer.C:
		return "queue_timeout"
	}
}

func (s *Server) SetStorage(free uint64, blocked bool) {
	s.freeBytes.Store(free)
	s.storageBlocked.Store(blocked)
}
func (s *Server) Serving(expires time.Time) { s.expires.Store(expires.Unix()); s.serving.Store(true) }
func (s *Server) Drain()                    { s.draining.Store(true) }
