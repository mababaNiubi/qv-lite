package server

import (
	"crypto/rand"
	"errors"
	"slices"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

func actions(v string) uint8 {
	switch v {
	case "select":
		return selectRows
	case "insert":
		return insertRows
	case "both":
		return selectRows | insertRows
	}
	return 0
}
func label(mask uint8) string { return [...]string{"none", "select", "insert", "both"}[mask] }

func (s *Server) control(o reply, admin bool, op, hash string, b []byte) {
	// Never hold the policy writer across network writes. Catalog reads use a
	// snapshot and do not contend with password changes or key revocation.
	if op != "GET databases" && op != "POST list-tables" && op != "POST describe" {
		s.edit.Lock()
		defer s.edit.Unlock()
	}
	who, ok := s.identity(hash, admin)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	p := s.current.Load()
	switch op {
	case "GET status":
		o.send(200, response{
			"revision": p.Revision, "resources": s.store.Resources(),
			"free_bytes": s.freeBytes.Load(), "writes_blocked": s.storageBlocked.Load(), "recovery_required": s.unhealthyDatabases(), "certificate_expires": s.expires.Load(), "draining": s.draining.Load(),
			"sync_requests": s.commits.requests.Load(), "sync_rounds": s.commits.rounds.Load(),
			"sync_round_ns": s.commits.roundNS.Load(), "sync_wait_ns": s.commits.waitNS.Load(),
			"sync_publish_ns": s.commits.publishNS.Load(),
			"write_append_ns": s.commits.appendNS.Load(),
			"accounts":        len(p.Users), "keys": len(p.Keys),
		})
	case "GET audit":
		o.send(200, response{"events": p.Audit, "recent_access": s.access.snapshot(), "revision": p.Revision})
	case "GET users":
		users := []response{}
		for name, a := range p.Users {
			users = append(users, response{"username": name, "kind": a.Kind, "id": a.ID, "enabled": a.Enabled, "pending": a.Activation != ""})
		}
		o.send(200, response{"users": users, "revision": p.Revision})
	case "GET keys":
		keys := []response{}
		for _, k := range p.Keys {
			keys = append(keys, response{"id": k.ID, "username": k.User, "name": k.Name, "db": k.DB, "table": k.Table, "action": label(k.Actions), "expires": k.Expires})
		}
		o.send(200, response{"keys": keys, "revision": p.Revision})
	case "POST permissions":
		var q struct{ Username string }
		if !parse(b, &q) {
			o.fail(400, "INVALID_REQUEST")
			return
		}
		a := p.Users[q.Username]
		if a == nil {
			o.fail(404, "NOT_FOUND")
			return
		}
		grants := []response{}
		for db, byTable := range a.Grants {
			for table, g := range byTable {
				scope := "table"
				if table == "" {
					scope = "database"
				}
				grants = append(grants, response{"db": db, "table": table, "scope": scope, "action": label(g.Actions)})
			}
		}
		o.send(200, response{"username": q.Username, "grants": grants, "revision": p.Revision})
	case "GET databases", "POST list-tables", "POST describe":
		s.catalog(o, who, op, b)
	default:
		if !admin || time.Now().Unix()-who.issued >= 300 {
			o.fail(403, "RECENT_ADMIN_LOGIN_REQUIRED")
			return
		}
		switch op {
		case "POST databases", "POST tables", "POST fields":
			if s.storageBlocked.Load() {
				o.fail(507, "LOW_DISK")
				return
			}
			s.ddl(o, who.name, op, b)
		default:
			s.mutate(o, who.name, op, b)
		}
	}
}

func (s *Server) mutate(o reply, actor, op string, b []byte) {
	n := s.clone()
	result := response{}
	var target string
	bad := func() { o.fail(400, "INVALID_REQUEST") }
	conflict := func() { o.fail(409, "CONFLICT") }
	switch op {
	case "POST users":
		var q struct{ Username, Kind string }
		if !parse(b, &q) || !username.MatchString(q.Username) || !slices.Contains([]string{"admin", "person", "service"}, q.Kind) {
			bad()
			return
		}
		if n.Users[q.Username] != nil {
			conflict()
			return
		}
		a := newAccount(q.Kind)
		target = q.Username
		n.Users[target] = a
		result["id"] = a.ID
		if a.Kind != "service" {
			activate(a, result)
		}
	case "PATCH users", "POST reset", "DELETE users":
		var q struct {
			Username string
			Revision uint64
			Enabled  *bool
		}
		if !parse(b, &q) || (op == "PATCH users") != (q.Enabled != nil) {
			bad()
			return
		}
		target = q.Username
		a := n.Users[target]
		if a == nil || n.Revision != q.Revision || target == actor {
			conflict()
			return
		}
		if op == "POST reset" {
			if a.Kind != "person" || !a.Enabled {
				bad()
				return
			}
			a.Salt = nil
			a.Verifier = nil
			activate(a, result)
		} else if op == "DELETE users" {
			delete(n.Users, target)
		} else {
			if a.Enabled == *q.Enabled {
				conflict()
				return
			}
			a.Enabled = *q.Enabled
			if !a.Enabled {
				a.Activation = ""
				a.Deadline = 0
			}
		}
		a.Generation++
		for hash, k := range n.Keys {
			if k.User == target {
				delete(n.Keys, hash)
			}
		}
	case "POST grants", "DELETE grants":
		var q struct {
			Username, DB, Table, Scope, Action string
			Revision                           uint64
		}
		if !parse(b, &q) || q.DB == "" || actions(q.Action) == 0 || (q.Table == "" && q.Scope != "database") || (q.Table != "" && q.Scope != "" && q.Scope != "table") {
			bad()
			return
		}
		a := n.Users[q.Username]
		if n.Revision != q.Revision || a == nil || a.Kind == "admin" {
			conflict()
			return
		}
		target = q.Username + " " + q.DB + "/" + q.Table + " " + q.Action
		g, err := s.scope(q.DB, q.Table)
		if err != nil {
			catalogError(o, err)
			return
		}
		if a.Grants[q.DB] == nil {
			a.Grants[q.DB] = map[string]grant{}
		}
		old := a.Grants[q.DB][q.Table]
		if old.Identity == g.Identity && old.TableID == g.TableID {
			g.Actions = old.Actions
		}
		if op == "POST grants" {
			g.Actions |= actions(q.Action)
		} else {
			g.Actions &^= actions(q.Action)
		}
		if g.Actions == 0 {
			delete(a.Grants[q.DB], q.Table)
		} else {
			a.Grants[q.DB][q.Table] = g
		}
		if len(a.Grants[q.DB]) == 0 {
			delete(a.Grants, q.DB)
		}
		result["action"] = label(g.Actions)
	case "POST keys":
		var q struct {
			Username, Name, DB, Table, Action string
			Revision                          uint64
			Days                              int
		}
		if !parse(b, &q) || !username.MatchString(q.Name) || q.Table == "" || actions(q.Action) == 0 || q.Days < 1 || q.Days > 365 {
			bad()
			return
		}
		a := n.Users[q.Username]
		if n.Revision != q.Revision || a == nil || a.Kind != "service" || !a.Enabled {
			conflict()
			return
		}
		for _, k := range n.Keys {
			if k.User == q.Username && k.Name == q.Name {
				conflict()
				return
			}
		}
		g, err := s.scope(q.DB, q.Table)
		if err != nil {
			catalogError(o, err)
			return
		}
		mask := actions(q.Action)
		if (principal{account: a}).allowed(q.DB, q.Table, g)&mask != mask {
			o.fail(403, "EXCEEDS_GRANT")
			return
		}
		id, token := rand.Text(), rand.Text()
		exp := time.Now().Unix() + int64(q.Days)*86400
		n.Keys[digest(token)] = &machineKey{ID: id, User: q.Username, Name: q.Name, DB: q.DB, Table: q.Table, Actions: mask, Expires: exp, Generation: a.Generation, Scope: g}
		target = q.Username + " " + id
		result["id"] = id
		result["access_token"] = token
		result["expires"] = exp
	case "DELETE keys":
		var q struct {
			ID       string
			Revision uint64
		}
		if !parse(b, &q) || q.ID == "" {
			bad()
			return
		}
		if n.Revision != q.Revision {
			conflict()
			return
		}
		for hash, k := range n.Keys {
			if k.ID == q.ID {
				target = q.ID
				delete(n.Keys, hash)
				break
			}
		}
		if target == "" {
			o.fail(404, "NOT_FOUND")
			return
		}
	default:
		o.fail(404, "NOT_FOUND")
		return
	}
	n.record(actor, op, target)
	if s.publish(n) != nil {
		o.fail(503, "COMMIT_UNKNOWN")
		return
	}
	result["revision"] = n.Revision
	o.send(200, result)
}

func activate(a *account, r response) {
	code := rand.Text()
	a.Activation = digest(code)
	a.Deadline = time.Now().Add(time.Hour).Unix()
	r["activation_code"] = code
	r["expires"] = a.Deadline
}

func catalogError(o reply, err error) {
	switch {
	case errors.Is(err, errRetiring):
		o.fail(429, "DATABASE_CLOSING")
	case errors.Is(err, tsdb.ErrCatalogNotFound):
		o.fail(404, "NOT_FOUND")
	case errors.Is(err, tsdb.ErrCatalogExists):
		o.fail(409, "ALREADY_EXISTS")
	case errors.Is(err, tsdb.ErrFieldDefinition):
		o.fail(422, "INVALID_FIELDS")
	case errors.Is(err, tsdb.ErrCatalogName):
		o.fail(422, "INVALID_NAME")
	default:
		o.fail(503, "CATALOG_ERROR")
	}
}
