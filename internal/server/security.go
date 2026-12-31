package server

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/qv-lite/tsdb/disk"
	"golang.org/x/crypto/argon2"
)

// Security metadata is independent of the engine's catalog. Only the publisher
// mutates a private copy. The hot path never waits for a password hash or fsync.
type policy struct {
	Version  int
	Anchor   string
	Revision uint64
	Setup    string
	Deadline int64
	Users    map[string]*account
	Keys     map[string]*machineKey
	Audit    []event
	Pending  *ddlIntent `json:",omitempty"`
}
type account struct {
	ID, Kind       string
	Enabled        bool
	Generation     uint64
	Salt, Verifier []byte
	Activation     string
	Deadline       int64
	Grants         map[string]map[string]grant // database -> table (empty for database scope)
}
type grant struct {
	Identity string `json:"identity"`
	TableID  uint32 `json:"table_id"`
	Actions  uint8  `json:"actions"`
}

const (
	selectRows uint8 = 1
	insertRows uint8 = 2
)

type machineKey struct {
	ID, User, Name, DB, Table string
	Actions                   uint8
	Expires                   int64
	Generation                uint64
	Scope                     grant
}
type event struct {
	Time     int64  `json:"time"`
	Actor    string `json:"actor"`
	Action   string `json:"action"`
	Target   string `json:"target"`
	Revision uint64 `json:"revision"`
}
type session struct {
	subject      string
	user         string
	generation   uint64
	issued, last int64
}

// Keep the original combined write limit when the processing slot is
// handed off to a new request before the WAL receipt is available.
const (
	writeProcessors = 8
	queuedWrites    = 8
)

type Server struct {
	gov                                                       governor
	obs                                                       observation
	access                                                    accessHistory
	commits                                                   syncGroup
	writeInFlight                                             chan struct{}
	pipelineCredits                                           chan struct{}
	writeQueue                                                chan struct{}
	streamSlots                                               chan struct{}
	scans, shortScans                                         chan struct{}
	ready                                                     chan struct{}
	store                                                     *tsdb.Store
	dir                                                       string
	signing                                                   []byte
	anchor                                                    string
	current                                                   atomic.Pointer[policy]
	edit                                                      sync.Mutex
	mu                                                        sync.Mutex
	sessions                                                  map[string]session
	attempts                                                  map[string]limit
	hashSlots, dataSlots, latestSlots, querySlots, adminSlots chan struct{}
	failed                                                    atomic.Bool
	storageBlocked                                            atomic.Bool
	recovery                                                  atomic.Pointer[[]string]
	freeBytes                                                 atomic.Uint64
	expires                                                   atomic.Int64
	draining                                                  atomic.Bool
	serving                                                   atomic.Bool
	metaMu                                                    sync.RWMutex
	meta                                                      map[metaKey]metaEntry
}

// metaEntry caches immutable catalog identifiers (database identity, table
// ID and scalar kind). Database/table permissions are always re-evaluated
// against the current principal, and the live database handle is still
// opened per request, so revocation and idle reopen semantics are unchanged.
type metaKey struct{ db, table string }
type metaEntry struct {
	identity string
	tableID  uint32
	kind     tsdb.TableKind
}
type limit struct {
	start int64
	count int
}
type principal struct {
	name    string
	account *account
	key     *machineKey
	issued  int64
}

func digest(s string) string {
	b := sha256.Sum256([]byte(s))
	var encoded [64]byte
	hex.Encode(encoded[:], b[:])
	return string(encoded[:])
}
func verifyCode(hash, s string) bool {
	return s != "" && subtle.ConstantTimeCompare([]byte(hash), []byte(digest(s))) == 1
}
func hashPassword(password string, salt []byte) []byte {
	return argon2.IDKey([]byte(password), salt, 2, 19*1024, 1, 32)
}
func goodPassword(s, name string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	return len(s) <= 512 && utf8.RuneCountInString(lower) >= 15 &&
		!strings.Contains(lower, "password123") && lower != "123456789012345" && lower != "1234567890123456" && lower != strings.ToLower(name) &&
		strings.Trim(lower, string([]rune(lower)[0])) != ""
}
func newAccount(kind string) *account {
	return &account{ID: rand.Text(), Kind: kind, Enabled: true, Generation: 1, Grants: make(map[string]map[string]grant)}
}
func (a *account) setPassword(salt, verifier []byte) {
	a.Generation++
	a.Salt, a.Verifier = salt, verifier
	a.Activation = ""
	a.Deadline = 0
}
func (p *policy) record(actor, action, target string) {
	p.Revision++
	p.Audit = append(p.Audit, event{time.Now().Unix(), actor, action, target, p.Revision})
	if len(p.Audit) > 512 {
		p.Audit = p.Audit[len(p.Audit)-512:]
	}
}
func (s *Server) mac(data []byte) []byte {
	h := hmac.New(sha256.New, s.signing)
	h.Write(data)
	return h.Sum(nil)
}
func (s *Server) publish(next *policy) error {
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.dir, ".security-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(append(s.mac(data), data...)); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(s.dir, "security.bin")); err != nil {
		return err
	}
	if err = disk.SyncDir(s.dir); err != nil {
		s.failed.Store(true)
		return err
	}
	s.current.Store(next)
	return nil
}
func (s *Server) clone() *policy {
	// Only the serialized administrator path clones; readers use immutable maps.
	raw, _ := json.Marshal(s.current.Load())
	var p policy
	if err := json.Unmarshal(raw, &p); err != nil {
		panic(err)
	}
	return &p
}

// Open is called with the store exclusively held. A missing security file
// never triggers automatic setup. The anchor binds it to this engine instance.
func Open(store *tsdb.Store, dir, anchor string, initialize bool) (*Server, error) {
	ids, err := store.DatabaseIdentities()
	if err != nil {
		return nil, err
	}
	if ids[anchor] == "" {
		return nil, errors.New("missing anchor database")
	}
	key, err := os.ReadFile(filepath.Join(dir, "security.key"))
	if initialize && os.IsNotExist(err) {
		if _, e := os.Stat(filepath.Join(dir, "security.bin")); !os.IsNotExist(e) {
			return nil, errors.New("refuse to overwrite security state")
		}
		key = make([]byte, 32)
		rand.Read(key)
		err = secretFile(filepath.Join(dir, "security.key"), key)
	} else if initialize {
		return nil, errors.New("already initialized")
	}
	if err != nil || len(key) != 32 {
		return nil, errors.New("missing or invalid security.key")
	}
	s := &Server{
		obs:   observation{started: time.Now(), disk: make(chan struct{}, 1)},
		ready: make(chan struct{}), store: store, dir: dir, anchor: ids[anchor], signing: key,
		sessions: map[string]session{}, attempts: map[string]limit{},
		hashSlots: make(chan struct{}, 2), adminSlots: make(chan struct{}, 8),
		dataSlots:       make(chan struct{}, writeProcessors),
		writeQueue:      make(chan struct{}, queuedWrites),
		pipelineCredits: make(chan struct{}, queuedWrites/2),
		writeInFlight:   make(chan struct{}, writeProcessors+queuedWrites),
		streamSlots:     make(chan struct{}, 16),
		latestSlots:     make(chan struct{}, 4),
		querySlots:      make(chan struct{}, 4), scans: make(chan struct{}, 2), shortScans: make(chan struct{}, 2),
	}
	if initialize {
		code := rand.Text()
		p := &policy{Version: 1, Anchor: s.anchor, Users: map[string]*account{}, Keys: map[string]*machineKey{}, Setup: digest(code), Deadline: time.Now().Add(24 * time.Hour).Unix()}
		if err = secretFile(filepath.Join(dir, "setup.code"), []byte(code)); err != nil {
			return nil, err
		}
		if err = s.publish(p); err != nil {
			return nil, err
		}
		return s, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, "security.bin"))
	if err != nil {
		return nil, err
	}
	var p policy
	if len(raw) <= 32 || !hmac.Equal(raw[:32], s.mac(raw[32:])) || json.Unmarshal(raw[32:], &p) != nil || p.Version != 1 || p.Anchor != s.anchor || p.Users == nil || p.Keys == nil || ((p.Setup != "") != (len(p.Users) == 0)) {
		return nil, errors.New("invalid security state or store identity")
	}
	s.current.Store(&p)
	if p.Pending != nil {
		if err := s.reconcileDDL(); err != nil {
			return nil, err
		}
	}
	if p.Setup == "" {
		close(s.ready)
	}
	return s, nil
}
func secretFile(path string, b []byte) error {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	if _, e = f.Write(b); e == nil {
		e = f.Sync()
	}
	return errors.Join(e, f.Close())
}

func (s *Server) identity(hash string, admin bool) (principal, bool) {
	if hash == "" || s.failed.Load() {
		return principal{}, false
	}
	now := time.Now().Unix()
	p := s.current.Load()
	if k := p.Keys[hash]; k != nil {
		a := p.Users[k.User]
		if admin || now >= k.Expires || a == nil || !a.Enabled || a.Kind != "service" || a.Generation != k.Generation {
			return principal{}, false
		}
		return principal{name: k.User, account: a, key: k}, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.sessions[hash]
	if !ok {
		return principal{}, false
	}
	a := p.Users[t.user]
	if a == nil || a.ID != t.subject || !a.Enabled || a.Generation != t.generation || now-t.issued >= 900 || now-t.last >= 600 {
		delete(s.sessions, hash)
		return principal{}, false
	}
	if admin != (a.Kind == "admin") {
		return principal{}, false
	}
	if now != t.last {
		t.last = now
		s.sessions[hash] = t
	}
	return principal{name: t.user, account: a, issued: t.issued}, true
}
func (s *Server) issue(name string, a *account) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	if len(s.sessions) >= 4096 {
		for h, t := range s.sessions {
			if now-t.last >= 600 || now-t.issued >= 900 {
				delete(s.sessions, h)
			}
		}
		if len(s.sessions) >= 4096 {
			return ""
		}
	}
	token := rand.Text()
	s.sessions[digest(token)] = session{a.ID, name, a.Generation, now, now}
	return token
}

// Both listeners are loopback-only. Bound attempts per listener and account,
// including arbitrary unknown names, before allocating Argon2 memory.
func (s *Server) admitLogin(name string, admin bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	if len(s.attempts) >= 256 {
		for n, v := range s.attempts {
			if now-v.start >= 60 {
				delete(s.attempts, n)
			}
		}
	}
	for _, b := range []struct {
		key string
		max int
	}{{fmt.Sprint(admin), 60}, {fmt.Sprint(admin, "/", name), 10}} {
		v, ok := s.attempts[b.key]
		if !ok && len(s.attempts) >= 256 {
			return false
		}
		if now-v.start >= 60 {
			v = limit{start: now}
		}
		if v.count >= b.max {
			return false
		}
		v.count++
		s.attempts[b.key] = v
	}
	return true
}

func (s *Server) Ready() <-chan struct{} { return s.ready }

// OfflineRecovery is only called by the process holding the exclusive
// store lock, before opening either listener. It never creates a principal.
func (s *Server) OfflineRecovery(name, file string) error {
	s.edit.Lock()
	defer s.edit.Unlock()
	n := s.clone()
	var code string
	if name == "" {
		if n.Setup == "" || len(n.Users) != 0 {
			return errors.New("setup already completed")
		}
		code = rand.Text()
		n.Setup = digest(code)
		n.Deadline = time.Now().Add(24 * time.Hour).Unix()
		n.record("local", "renew-setup", "")
	} else {
		a := n.Users[name]
		if a == nil || a.Kind != "admin" || !a.Enabled {
			return errors.New("enabled administrator required")
		}
		a.Generation++
		a.Salt = nil
		a.Verifier = nil
		result := response{}
		activate(a, result)
		code = result["activation_code"].(string)
		n.record("local", "recover-admin", name)
	}
	if e := secretFile(file, []byte(code)); e != nil {
		return e
	}
	if e := disk.SyncDir(filepath.Dir(file)); e != nil {
		return e
	}
	return s.publish(n)
}

// ResetRestoredCredentials runs before publishing a restored instance.
// A backup cannot prove which credentials were revoked after it was taken.
func (s *Server) ResetRestoredCredentials() error {
	n := s.clone()
	clear(n.Keys)
	for _, a := range n.Users {
		a.Generation++
		a.Enabled = a.Enabled && a.Kind == "admin"
		a.Verifier = nil
		a.Salt = nil
		a.Activation = ""
		a.Deadline = 0
	}
	if n.Setup != "" {
		n.Setup = digest(rand.Text())
		n.Deadline = 0
	}
	if e := os.Remove(filepath.Join(s.dir, "setup.code")); e != nil && !os.IsNotExist(e) {
		return e
	}
	n.record("local", "restore-reset", "all")
	return s.publish(n)
}
