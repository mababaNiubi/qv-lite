package server

import (
	"github.com/mababaNiubi/qv-lite/tsdb"
	"slices"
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
		d, e := s.store.Database(db)
		if e != nil {
			return grant{}, e
		}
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
	db, err := s.store.Database(q.DB)
	if err != nil {
		catalogError(o, err)
		return
	}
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
	var revision uint32
	switch op {
	case "POST databases":
		var only struct{ DB string }
		if !parse(b, &only) {
			o.fail(400, "INVALID_REQUEST")
			return
		}
		_, err = s.store.CreateDatabase(q.DB)
	default:
		if q.Table == "" {
			o.fail(400, "INVALID_REQUEST")
			return
		}
		db, e := s.store.Database(q.DB)
		if e != nil {
			catalogError(o, e)
			return
		}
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
			err = db.AddFields(q.Table, q.Fields)
			revision = q.Revision + 1
		} else {
			if q.Revision != 0 || q.Precision < 0 || q.Precision > 19 || q.Kind != "float" && q.Precision != 0 || q.Kind != "structure" && q.Fields != nil {
				o.fail(400, "INVALID_REQUEST")
				return
			}
			switch q.Kind {
			case "float":
				err = db.CreateFloatTable(q.Table, q.Precision)
			case "int", "bool", "string", "unknown":
				err = db.CreateTable(q.Table, tsdb.TableKind(q.Kind))
			case "structure":
				err = db.CreateStructureTable(q.Table, q.Fields)
			default:
				o.fail(422, "INVALID_KIND")
				return
			}
			revision = 1
		}
	}
	if err != nil {
		catalogError(o, err)
		return
	}
	// Engine DDL commits first. A failed audit commit cannot roll it back.
	n := s.clone()
	n.record(actor, op, q.DB+"/"+q.Table)
	if s.publish(n) != nil {
		o.fail(503, "COMMIT_UNKNOWN")
		return
	}
	o.send(200, response{"db": q.DB, "table": q.Table, "schema_revision": revision, "revision": n.Revision})
}
