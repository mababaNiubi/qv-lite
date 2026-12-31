// Package client is the Go SDK for the authenticated qv-lite data service.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

var (
	ErrClosed     = errors.New("qv: closed")
	ErrUnknown    = errors.New("qv: write outcome unknown")
	ErrIncomplete = errors.New("qv: incomplete or invalid stream")
	ErrInvalid    = wire.ErrFormat
)

type Error struct {
	Status          int
	Code, RequestID string
	rejected        bool
}

func (e *Error) Error() string {
	return fmt.Sprintf("qv: HTTP %d %s (%s)", e.Status, e.Code, e.RequestID)
}

type Options struct {
	Profile            string // Trusted client.json, including the local TLS certificate.
	Token              string // Service key or existing data session.
	Username, Password string // Alternatively, request a data session.
}

type Client struct {
	login              bool
	auth               sync.RWMutex
	refreshing         chan struct{}
	username, password string
	retryAt            time.Time
	lastAuthErr        error
	once               sync.Once
	http               *http.Client
	url, token         string
	root               context.Context
	cancel             context.CancelFunc
	streamHTTP         *http.Client
	lanesMu            sync.Mutex
	lanes              map[Table]*tableLane
	streamMu           sync.Mutex
	streamOpenMu       sync.Mutex
	stream             *writeStream
	streamIdleMu       sync.Mutex
	streamIdleTimer    *time.Timer
	streamIdleAfter    time.Duration
	streamOff          bool
	streamRetryAt      time.Time
}

type Table struct{ DB, Name, Kind string }

// Point holds a nanosecond timestamp and either raw numeric bits or text.
type Point = wire.Row

func Float(tag string, t int64, v float64) Point {
	return Point{Kind: "float", Tag: tag, Time: t, Bits: math.Float64bits(v)}
}
func Int(tag string, t, v int64) Point { return Point{Kind: "int", Tag: tag, Time: t, Bits: uint64(v)} }
func Bool(tag string, t int64, v bool) Point {
	var b uint64
	if v {
		b = 1
	}
	return Point{Kind: "bool", Tag: tag, Time: t, Bits: b}
}
func String(tag string, t int64, v string) Point {
	return Point{Kind: "string", Tag: tag, Time: t, Text: v}
}

// Open shares a connection pool across all operations. Token authentication
// is checked by the server on each request. Password login runs immediately.
func Open(ctx context.Context, o Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.Profile == "" {
		o.Profile = os.Getenv("QV_PROFILE")
	}
	p, e := localapi.Load(o.Profile)
	if e != nil {
		return nil, e
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(p.Certificate)) {
		return nil, errors.New("qv: invalid local endpoint")
	}
	if o.Token == "" && (o.Username == "" || o.Password == "") || o.Token != "" && (o.Username != "" || o.Password != "") {
		return nil, errors.New("qv: specify token or login")
	}
	tr := &http.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		ForceAttemptHTTP2: true, MaxConnsPerHost: 8, MaxIdleConnsPerHost: 8,
		IdleConnTimeout: 25 * time.Second, DisableCompression: true, MaxResponseHeaderBytes: 16384,
	}
	root, cancel := context.WithCancel(context.Background())
	c := &Client{
		http: &http.Client{Transport: tr, Timeout: 35 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		root: root, cancel: cancel, url: "https://" + p.Address(false) + "/api/v2/", token: o.Token,
	}
	c.streamHTTP = &http.Client{Transport: tr, CheckRedirect: c.http.CheckRedirect}
	c.lanes = make(map[Table]*tableLane)
	c.streamIdleAfter = streamIdleAfter
	if o.Token == "" {
		c.login = true
		c.username, c.password = o.Username, o.Password
		if err := c.refresh(ctx, ""); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// SetToken rotates a service key for subsequent requests without replaying
// in-flight writes. Use the same identity and scope. Password clients renew
// their own sessions and cannot switch authentication modes.
func (c *Client) SetToken(token string) error {
	if c.login || token == "" || strings.ContainsAny(token, " \r\n\t") {
		return ErrInvalid
	}
	c.auth.Lock()
	defer c.auth.Unlock()
	if c.root.Err() != nil {
		return ErrClosed
	}
	c.token = token
	return nil
}

// Close cancels active operations. Close writers first to drain accepted data.
func (c *Client) Close() {
	c.once.Do(func() {
		c.cancel()
		c.streamMu.Lock()
		if c.stream != nil {
			c.stream.shutdown(nil)
		}
		c.streamMu.Unlock()
		c.streamIdleMu.Lock()
		if c.streamIdleTimer != nil {
			c.streamIdleTimer.Stop()
		}
		c.streamIdleMu.Unlock()
		c.auth.Lock()
		token := c.token
		c.password = ""
		c.auth.Unlock()
		if c.login && token != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			req, e := http.NewRequestWithContext(ctx, "POST", c.url+"logout", nil)
			if e == nil {
				req.Header.Set("Authorization", "Bearer "+token)
				if r, e := c.http.Do(req); e == nil {
					r.Body.Close()
				}
			}
		}
		c.http.CloseIdleConnections()
	})
}

func decode(r *http.Response, dst any) error {
	b, e := io.ReadAll(io.LimitReader(r.Body, 65537))
	if e != nil {
		return e
	}
	if len(b) > 65536 || json.Unmarshal(b, dst) != nil {
		return ErrIncomplete
	}
	return nil
}

func (c *Client) post(ctx context.Context, path, media string, b []byte, read func(*http.Response) error) error {
	c.auth.RLock()
	token := c.token
	c.auth.RUnlock()
	started := false
	err := c.request(ctx, path, media, b, token, func(r *http.Response) error { started = true; return read(r) })
	// Only a validated pre-admission rejection can trigger a replay.
	var remote *Error
	if !started && c.login && errors.As(err, &remote) && remote.Status == 401 && remote.Code == "UNAUTHORIZED" && remote.rejected && !errors.Is(err, ErrUnknown) {
		if e := c.refresh(ctx, token); e != nil {
			return e
		}
		c.auth.RLock()
		token = c.token
		c.auth.RUnlock()
		return c.request(ctx, path, media, b, token, read)
	}
	return err
}

// Only one refresh performs a password login; waiters may cancel independently.
func (c *Client) refresh(ctx context.Context, old string) error {
	for {
		c.auth.Lock()
		if c.root.Err() != nil {
			c.auth.Unlock()
			return ErrClosed
		}
		if old != c.token {
			c.auth.Unlock()
			return nil
		}
		if ch := c.refreshing; ch != nil {
			c.auth.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return ctx.Err()
			case <-c.root.Done():
				return ErrClosed
			}
		}
		if time.Now().Before(c.retryAt) {
			err := c.lastAuthErr
			c.auth.Unlock()
			return err
		}
		c.refreshing = make(chan struct{})
		raw, _ := json.Marshal(map[string]string{"username": c.username, "password": c.password})
		c.auth.Unlock()
		var result struct {
			Token string `json:"access_token"`
		}
		err := c.request(ctx, "login", "application/json", raw, "", func(r *http.Response) error { return decode(r, &result) })
		if err == nil && result.Token == "" {
			err = ErrIncomplete
		}
		c.auth.Lock()
		if c.root.Err() != nil {
			err = ErrClosed
		}
		if err == nil {
			c.token = result.Token
		} else if ctx.Err() == nil {
			c.retryAt = time.Now().Add(time.Second)
			c.lastAuthErr = err
		}
		close(c.refreshing)
		c.refreshing = nil
		c.auth.Unlock()
		return err
	}
}
func (c *Client) request(ctx context.Context, path, media string, b []byte, token string, read func(*http.Response) error) error {
	if c.root.Err() != nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.root, cancel)
	defer stop()
	req, e := http.NewRequestWithContext(ctx, "POST", c.url+path, bytes.NewReader(b))
	if e != nil {
		return e
	}
	req.GetBody = nil
	var ticket *admission
	if path == "batches" {
		ticket, _ = ctx.Value(admissionKey{}).(*admission)
		if ticket != nil {
			req = ticket.trace(req)
		}
	}
	req.Header.Set("Content-Type", media)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	r, e := c.http.Do(req)
	if e == nil {
		defer r.Body.Close()
		if r.StatusCode == 200 {
			e = read(r)
		} else {
			var p struct {
				Code, Outcome string
				ID            string `json:"request_id"`
			}
			e = decode(r, &p)
			if e == nil {
				if p.Code == "" || p.ID == "" || p.ID != r.Header.Get("X-Request-ID") {
					e = ErrIncomplete
				} else {
					e = &Error{r.StatusCode, p.Code, p.ID, p.Outcome == "rejected"}
					if p.Outcome == "rejected" && r.StatusCode >= 400 && (ticket == nil || !ticket.seen.Load()) {
						return e
					}
				}
			}
		}
	}
	if e != nil && path == "batches" {
		return fmt.Errorf("%w: %w", ErrUnknown, e)
	}
	return e
}

// Write returns nil only after the database durability barrier succeeds.
func (c *Client) Write(ctx context.Context, t Table, rows []Point) error {
	b, e := wire.Encode(nil, wire.Batch{DB: t.DB, Table: t.Name, Kind: t.Kind, Rows: rows})
	if e != nil {
		return e
	}
	return c.writeBatch(ctx, b, len(rows))
}
func (c *Client) writeBatch(ctx context.Context, b []byte, n int) error {
	return c.post(ctx, "batches", wire.Media, b, func(r *http.Response) error {
		var a struct {
			Written int
			Outcome string
			ID      string `json:"request_id"`
		}
		if e := decode(r, &a); e != nil {
			return e
		}
		if a.Written != n || a.Outcome != "durable" || a.ID == "" || a.ID != r.Header.Get("X-Request-ID") {
			return ErrIncomplete
		}
		return nil
	})
}

// Scan visits one series in [start,end). A callback error stops the stream.
// Only nil confirms a complete result, even after successful callbacks.
func (c *Client) Scan(ctx context.Context, t Table, tag string, start, end int64, visit func([]Point) error) error {
	if !valid(t) || !wire.Name(tag) || start < 0 || end <= start || visit == nil {
		return ErrInvalid
	}
	b, _ := json.Marshal(map[string]string{"db": t.DB, "table": t.Name, "tag": tag, "start": strconv.FormatInt(start, 10), "end": strconv.FormatInt(end, 10)})
	return c.post(ctx, "scan", "application/json", b, func(r *http.Response) error {
		if r.Header.Get("Content-Type") != wire.Media {
			return ErrIncomplete
		}
		var h [12]byte
		var total uint64
		last := int64(-1)
		var buf []byte
		var rows []Point
		for {
			if _, err := io.ReadFull(r.Body, h[:]); err != nil {
				return fmt.Errorf("%w: %w", ErrIncomplete, err)
			}
			n := binary.LittleEndian.Uint32(h[:])
			if n > wire.MaxBytes || binary.LittleEndian.Uint64(h[4:]) != total {
				return ErrIncomplete
			}
			if n == 0 {
				if _, err := io.ReadFull(r.Body, h[:1]); err != io.EOF {
					return ErrIncomplete
				}
				return nil
			}
			if int(n) > cap(buf) {
				buf = make([]byte, n)
			}
			if _, err := io.ReadFull(r.Body, buf[:n]); err != nil {
				return fmt.Errorf("%w: %w", ErrIncomplete, err)
			}
			v, err := wire.Parse(buf[:n])
			if err != nil || v.DB != t.DB || v.Table != t.Name || v.Kind != t.Kind {
				return ErrIncomplete
			}
			rows, err = v.DecodeInto(rows)
			if err != nil {
				return ErrIncomplete
			}
			for _, row := range rows {
				if row.Tag != tag || row.Time <= last || row.Time < start || row.Time >= end {
					return ErrIncomplete
				}
				last = row.Time
			}
			if err := visit(rows); err != nil {
				return err
			}
			total += uint64(len(rows))
		}
	})
}
func valid(t Table) bool { return wire.Name(t.DB) && wire.Name(t.Name) && wire.ValidKind(t.Kind) }
