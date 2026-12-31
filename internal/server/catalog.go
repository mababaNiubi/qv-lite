package server

import (
	"errors"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"slices"
	"time"
)

// An exact grant and a database grant are additive. A key can only narrow them.
func (u principal) allowed(db, table string, g grant) uint8 {
	entries := u.account.Grants[db]
	var mask uint8
	if all := entries[""]; all.Identity == g.Identity {
		mask = all.Actions
	}
	if one := entries[table]; one.Identity == g.Identity && one.TableID == g.TableID {
		mask |= one.Actions
	}
	if k := u.key; k != nil {
		if k.DB != db || k.Table != table || k.Scope.Identity != g.Identity || k.Scope.TableID != g.TableID {
			return 0
		}
		mask &= k.Actions
	}
	return mask
}

func (u principal) visible(db, table string) bool {
	if u.account.Kind == "admin" {
		return true
	}
	if k := u.key; k != nil && (db != k.DB || table != "" && table != k.Table) {
		return false
	}
	entries := u.account.Grants[db]
	return len(entries) > 0 && (table == "" || entries[""].Actions != 0 || entries[table].Actions != 0)
}

func (s *Server) scope(db, table string) (grant, error) {
	id, err := s.store.DatabaseIdentity(db)
	if err != nil {
		return grant{}, err
	}
	g := grant{Identity: id}
	if table != "" {
		d, e := s.metadataDB(db)
		if e != nil {
			return grant{}, e
		}
		defer s.gov.unpin(db)
		g.TableID, err = d.TableID(table)
	}
	return g, err
}

func (s *Server) catalog(o reply, u principal, op string, b []byte) {
	ids, err := s.store.DatabaseIdentities()
	if err != nil {
		catalogError(o, err)
		return
	}
	admin := u.account.Kind == "admin"
	if op == "GET databases" {
		names := []string{}
		for name, id := range ids {
			if !u.visible(name, "") {
				continue
			}
			if !admin {
				visible := false
				for table, g := range u.account.Grants[name] {
					if g.Identity != id {
						continue
					}
					if u.key != nil {
						if u.allowed(name, u.key.Table, u.key.Scope) == 0 {
							continue
						}
					}
					if table == "" || g.Actions != 0 {
						visible = true
						break
					}
				}
				if !visible {
					continue
				}
			}
			names = append(names, name)
		}
		slices.Sort(names)
		o.send(200, response{"databases": names})
		return
	}
	var q struct{ DB, Table string }
	if !parse(b, &q) || q.DB == "" || (op == "POST describe") != (q.Table != "") {
		o.fail(400, "INVALID_REQUEST")
		return
	}
	if !u.visible(q.DB, q.Table) {
		o.fail(403, "FORBIDDEN")
		return
	}
	db, err := s.metadataDB(q.DB)
	if err != nil {
		catalogError(o, err)
		return
	}
	defer s.gov.unpin(q.DB)
	tables := []response{}
	names := []string{q.Table}
	if q.Table == "" {
		names = db.TableNames()
	}
	for _, name := range names {
		if !u.visible(q.DB, name) {
			continue
		}
		id, e := db.TableID(name)
		if e != nil {
			catalogError(o, e)
			return
		}
		mask := u.allowed(q.DB, name, grant{Identity: ids[q.DB], TableID: id})
		if !admin && mask == 0 {
			continue
		}
		d, e := db.DescribeTable(name)
		if e != nil {
			catalogError(o, e)
			return
		}
		info := response{"table": name, "id": id, "kind": d.Kind, "precision": d.FloatPrecision, "revision": d.Revision, "action": label(mask)}
		if q.Table != "" {
			info["fields"] = d.Fields
			info["partition"] = d.PartitionInterval.String()
		}
		tables = append(tables, info)
	}
	if q.Table != "" && len(tables) == 0 {
		o.fail(403, "FORBIDDEN")
		return
	}
	o.send(200, response{"db": q.DB, "tables": tables})
}

func (s *Server) ddl(o reply, actor, op string, b []byte) {
	var q struct {
		DB, Table, Kind string
		Precision       int
		Fields          []tsdb.Field
		Revision        uint32
	}
	if !parse(b, &q) || q.DB == "" || len(q.DB) > 4096 || len(q.Table) > 4096 {
		o.fail(400, "INVALID_REQUEST")
		return
	}
	var err error
	if s.rejectFailedDatabase(o, q.DB) {
		return
	}
	var revision uint32
	intent := ddlIntent{Actor: actor, Action: op, DB: q.DB, Table: q.Table, Before: q.Revision, Started: time.Now().Unix()}
	begin := func() bool {
		n := s.clone()
		n.Pending = &intent
		if err := s.publish(n); err != nil {
			o.fail(503, "AUDIT_UNAVAILABLE")
			return false
		}
		return true
	}
	switch op {
	case "POST databases":
		var only struct{ DB string }
		if !parse(b, &only) {
			o.fail(400, "INVALID_REQUEST")
			return
		}
		if _, e := s.store.DatabaseIdentity(q.DB); !errors.Is(e, tsdb.ErrCatalogNotFound) {
			if e == nil {
				e = tsdb.ErrCatalogExists
			}
			catalogError(o, e)
			return
		}
		if !begin() {
			return
		}
		_, err = s.store.CreateDatabase(q.DB)
		if err == nil && s.gov.pin(q.DB) {
			defer s.gov.unpin(q.DB)
		}
	default:
		if q.Table == "" {
			o.fail(400, "INVALID_REQUEST")
			return
		}
		db, e := s.metadataDB(q.DB)
		if e != nil {
			catalogError(o, e)
			return
		}
		defer s.gov.unpin(q.DB)
		if op == "POST fields" {
			if q.Kind != "" || len(q.Fields) == 0 || q.Precision != 0 {
				o.fail(400, "INVALID_REQUEST")
				return
			}
			def, e := db.DescribeTable(q.Table)
			if e != nil {
				catalogError(o, e)
				return
			}
			if def.Kind != tsdb.StructureKind || q.Revision != def.Revision {
				o.fail(409, "CONFLICT")
				return
			}
			if !begin() {
				return
			}
			err = db.AddFields(q.Table, q.Fields)
			revision = q.Revision + 1
		} else {
			if q.Revision != 0 || q.Precision < 0 || q.Precision > 19 || q.Kind != "float" && q.Precision != 0 || q.Kind != "structure" && q.Fields != nil {
				o.fail(400, "INVALID_REQUEST")
				return
			}
			if !slices.Contains([]string{"float", "int", "bool", "string", "unknown", "structure"}, q.Kind) {
				o.fail(422, "INVALID_KIND")
				return
			}
			if _, e := db.TableID(q.Table); !errors.Is(e, tsdb.ErrCatalogNotFound) {
				if e == nil {
					e = tsdb.ErrCatalogExists
				}
				catalogError(o, e)
				return
			}
			if !begin() {
				return
			}
			switch q.Kind {
			case "float":
				err = db.CreateFloatTable(q.Table, q.Precision)
			case "int", "bool", "string", "unknown":
				err = db.CreateTable(q.Table, tsdb.TableKind(q.Kind))
			case "structure":
				err = db.CreateStructureTable(q.Table, q.Fields)
			}
			revision = 1
		}
	}
	if err != nil {
		if errors.Is(err, tsdb.ErrFieldDefinition) || errors.Is(err, tsdb.ErrCatalogName) {
			if s.finishDDL("rejected ") == nil {
				catalogError(o, err)
				return
			}
		}
		// A storage error may have followed a successful catalog append.
		// Leave the intent on disk and refuse new work until exclusive reopen.
		s.failed.Store(true)
		o.fail(503, "COMMIT_UNKNOWN")
		return
	}
	if s.finishDDL("") != nil {
		s.failed.Store(true)
		o.fail(503, "COMMIT_UNKNOWN")
		return
	}
	o.send(200, response{"db": q.DB, "table": q.Table, "schema_revision": revision, "revision": s.current.Load().Revision})
}

type ddlIntent struct {
	Actor, Action, DB, Table string
	Before                   uint32
	Started                  int64
}

func (s *Server) finishDDL(prefix string) error {
	n := s.clone()
	d := n.Pending
	n.record(d.Actor, prefix+d.Action, d.DB+"/"+d.Table)
	n.Pending = nil
	return s.publish(n)
}

// Called only under exclusive store ownership, before either listener opens.
// Creates were checked absent under edit; field additions advance one revision.
func (s *Server) reconcileDDL() error {
	d := s.current.Load().Pending
	var err error
	switch d.Action {
	case "POST databases":
		_, err = s.store.DatabaseIdentity(d.DB)
	case "POST tables", "POST fields":
		db, e := s.store.Database(d.DB)
		if e != nil {
			return e
		}
		if d.Action == "POST tables" {
			_, err = db.TableID(d.Table)
		} else {
			def, e := db.DescribeTable(d.Table)
			if e != nil {
				return e
			}
			if def.Revision == d.Before {
				return s.finishDDL("not applied ")
			}
			if def.Revision != d.Before+1 {
				return errors.New("ambiguous schema revision")
			}
		}
	default:
		return errors.New("unknown pending catalog action")
	}
	if errors.Is(err, tsdb.ErrCatalogNotFound) {
		return s.finishDDL("not applied ")
	}
	if err != nil {
		return err
	}
	return s.finishDDL("recovered ")
}
