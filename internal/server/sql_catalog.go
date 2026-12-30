package server

import (
	"encoding/json"
	"strconv"
	"strings"
)

// Translate a single catalog statement to an existing, typed control operation.
// No SQL text is ever passed to the engine. DDL requires the admin listener.
func catalogSQL(b []byte, admin bool) (string, []byte, error) {
	var a struct {
		DB, SQL, Mode string
		Revision      uint64
		Params        map[string]json.RawMessage
		Cursor        string
		Page          int `json:"page_size"`
	}
	if !parse(b, &a) {
		return "", nil, invalid
	}
	tokens, e := lex(a.SQL)
	if e != nil || len(tokens) == 0 {
		return "", nil, invalid
	}
	p := parser{tokens: tokens}
	if !admin && tokens[0].k == 'i' {
		switch strings.ToLower(tokens[0].v) {
		case "select", "explain", "insert":
			return "", nil, nil
		}
	}
	if a.Page != 0 || a.Cursor != "" || a.Params != nil || a.Mode != "" && a.Mode != "read" || !admin && a.Revision != 0 {
		return "", nil, invalid
	}
	var op string
	body := response{}
	switch {
	case p.take("show"):
		switch {
		case !admin && p.take("series"):
			if a.DB == "" {
				return "", nil, invalid
			}
			p.want("from")
			table := p.ident()
			p.want("limit")
			n := p.pop()
			limit, e := strconv.Atoi(n.v)
			if n.k != 'n' || e != nil || limit <= 0 || limit > 1000 {
				return "", nil, invalid
			}
			op = "SHOW series"
			body["db"] = a.DB
			body["table"] = table
			body["limit"] = limit
		case p.take("databases"):
			op = "GET databases"
		case p.take("tables"):
			op = "POST list-tables"
			body["db"] = a.DB
		case admin && p.take("grants"):
			p.want("for")
			op = "POST permissions"
			body["username"] = p.ident()
		default:
			return "", nil, invalid
		}
	case p.take("describe"):
		op = "POST describe"
		body["db"] = a.DB
		body["table"] = p.ident()
	case !admin:
		return "", nil, invalid
	case p.take("create"):
		if p.take("database") {
			op = "POST databases"
			body["db"] = p.ident()
		} else {
			p.want("table")
			op = "POST tables"
			body["db"] = a.DB
			body["table"] = p.ident()
			p.want("(")
			p.want("value")
			body["kind"] = p.kind()
			p.want(")")
			if p.take("precision") {
				n := p.pop()
				v, e := strconv.Atoi(n.v)
				if n.k != 'n' || e != nil {
					return "", nil, invalid
				}
				body["precision"] = v
			}
		}
	case p.take("alter"):
		op = "POST fields"
		p.want("table")
		body["db"] = a.DB
		body["table"] = p.ident()
		p.want("add")
		p.want("field")
		field := p.ident()
		body["fields"] = []response{{"name": field, "kind": p.kind()}}
		body["revision"] = a.Revision
	default:
		verb := "to"
		op = "POST grants"
		if p.take("revoke") {
			verb = "from"
			op = "DELETE grants"
		} else {
			p.want("grant")
		}
		mask := uint8(0)
		for {
			if p.take("select") {
				mask |= selectRows
			} else if p.take("insert") {
				mask |= insertRows
			} else {
				return "", nil, invalid
			}
			if !p.take(",") {
				break
			}
		}
		p.want("on")
		db := p.ident()
		p.want(".")
		if a.DB != "" && a.DB != db {
			return "", nil, invalid
		}
		body["db"] = db
		body["table"] = p.ident()
		p.want(verb)
		body["username"] = p.ident()
		body["action"] = label(mask)
		body["revision"] = a.Revision
	}
	p.take(";")
	if a.Mode == "read" && (op == "POST tables" || op == "POST databases" || op == "POST fields" || op == "POST grants" || op == "DELETE grants") {
		return "", nil, invalid
	}
	if p.bad || len(p.tokens) != 0 {
		return "", nil, invalid
	}
	wire, e := json.Marshal(body)
	return op, wire, e
}
func (p *parser) kind() string {
	switch {
	case p.take("float64"):
		return "float"
	case p.take("int64"):
		return "int"
	case p.take("bool"):
		return "bool"
	case p.take("string"):
		return "string"
	}
	p.bad = true
	return ""
}
