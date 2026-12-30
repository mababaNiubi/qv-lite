package server

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"
)

type projection struct{ src, name string }
type plan struct {
	points                 []response
	db, table, tag, op, fn string
	lo, hi                 int64 // inclusive engine bounds
	width                  time.Duration
	fields                 []projection
	limit                  int
	explain                bool
	predicate              *predicate
}

func duration(s string) (time.Duration, error) {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 || s[0] == '0' {
		return 0, invalid
	}
	n, e := strconv.ParseInt(s[:i], 10, 64)
	unit := map[string]int64{"ns": 1, "us": 1e3, "ms": 1e6, "s": 1e9, "m": 60e9, "h": 3600e9, "d": 86400e9}[s[i:]]
	if e != nil || unit == 0 || n > math.MaxInt64/unit {
		return 0, invalid
	}
	return time.Duration(n * unit), nil
}

type token struct {
	k byte
	v string
}

func letter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' }
func digit(c byte) bool  { return c >= '0' && c <= '9' }
func lex(s string) ([]token, error) {
	var out []token
	if len(s) > 32768 {
		return nil, invalid
	}
	for i := 0; i < len(s); {
		if len(out) >= 4096 {
			return nil, invalid
		}
		start := i
		c := s[i]
		i++
		switch {
		case strings.ContainsRune(" \r\n\t", rune(c)):
			continue
		case c == '\'' || c == '"':
			var b strings.Builder
			for {
				if i >= len(s) {
					return nil, invalid
				}
				ch := s[i]
				i++
				if ch == c {
					if i >= len(s) || s[i] != c {
						break
					}
					i++
				}
				b.WriteByte(ch)
			}
			out = append(out, token{c, b.String()})
		case letter(c) || c == '$':
			kind := byte('i')
			if c == '$' {
				kind = '$'
				start++
				if i >= len(s) || !letter(s[i]) {
					return nil, invalid
				}
			}
			for i < len(s) && (letter(s[i]) || digit(s[i])) {
				i++
			}
			out = append(out, token{kind, s[start:i]})
		case digit(c) || c == '-':
			for i < len(s) && (digit(s[i]) || strings.ContainsRune(".eE+-", rune(s[i]))) {
				i++
			}
			if !json.Valid([]byte(s[start:i])) {
				return nil, invalid
			}
			out = append(out, token{'n', s[start:i]})
		case strings.ContainsRune("(),;.*=!<>", rune(c)):
			if (c == '<' || c == '>' || c == '!') && i < len(s) && s[i] == '=' {
				i++
			}
			out = append(out, token{'p', s[start:i]})
		default:
			return nil, invalid
		}
	}
	return out, nil
}

type parser struct {
	expanded, terms int
	tokens          []token
	params          map[string]json.RawMessage
	used            map[string]bool
	bad             bool
}

func (p *parser) pop() token {
	if len(p.tokens) == 0 {
		p.bad = true
		return token{}
	}
	t := p.tokens[0]
	p.tokens = p.tokens[1:]
	return t
}
func (p *parser) take(word string) bool {
	if len(p.tokens) == 0 {
		return false
	}
	t := p.tokens[0]
	if (t.k == 'i' || t.k == 'p') && strings.EqualFold(t.v, word) {
		p.pop()
		return true
	}
	return false
}
func (p *parser) want(word string) {
	if !p.take(word) {
		p.bad = true
	}
}
func (p *parser) ident() string {
	t := p.pop()
	if (t.k != 'i' && t.k != '"') || t.v == "" || len(t.v) > 4096 {
		p.bad = true
	}
	return t.v
}
func (p *parser) value() json.RawMessage {
	t := p.pop()
	switch t.k {
	case '$':
		v, ok := p.params[t.v]
		p.expanded += len(v)
		if p.expanded > 1<<20 {
			p.bad = true
			return nil
		}
		if !ok {
			p.bad = true
		}
		p.used[t.v] = true
		return v
	case '\'':
		b, _ := json.Marshal(t.v)
		return b
	case 'n':
		return json.RawMessage(t.v)
	case 'i':
		if strings.EqualFold(t.v, "true") || strings.EqualFold(t.v, "false") {
			return json.RawMessage(strings.ToLower(t.v))
		}
	}
	p.bad = true
	return nil
}
func (p *parser) text() string {
	var s string
	if json.Unmarshal(p.value(), &s) != nil || s == "" || len(s) > 4096 {
		p.bad = true
	}
	return s
}
func (p *parser) bucket() time.Duration {
	p.want("(")
	d, e := duration(p.text())
	if e != nil {
		p.bad = true
	}
	p.want(",")
	p.want("time")
	p.want(")")
	return d
}
func (p *parser) insert(q *plan) {
	p.want("insert")
	p.want("into")
	q.table = p.ident()
	for _, v := range []string{"(", "tag", ",", "time", ",", "value", ")", "values"} {
		p.want(v)
	}
	for !p.bad {
		p.want("(")
		tag := p.text()
		p.want(",")
		at := p.text()
		p.want(",")
		v := p.value()
		p.want(")")
		q.points = append(q.points, response{"tag": tag, "time": at, "value": v})
		if !p.take(",") {
			break
		}
	}
}
func (p *parser) selectList(q *plan) {
	p.want("select")
	names := map[string]bool{}
	agg := false
	for !p.bad {
		t := p.pop()
		src := strings.ToLower(t.v)
		name := src
		if t.k != 'i' || len(q.fields) >= 16 {
			p.bad = true
			return
		}
		switch src {
		case "time", "value":
		case "time_bucket":
			if q.width != 0 {
				p.bad = true
				return
			}
			q.width = p.bucket()
			src = "bucket"
			name = src
		default:
			if _, ok := functions[src]; !ok {
				p.bad = true
				return
			}
			agg = true
			q.fn = src
			p.want("(")
			if src == "count" {
				p.want("*")
			} else {
				p.want("value")
			}
			p.want(")")
		}
		if p.take("as") {
			name = p.ident()
		}
		if names[name] {
			p.bad = true
		}
		names[name] = true
		q.fields = append(q.fields, projection{src, name})
		if !p.take(",") {
			break
		}
	}
	q.op = "range"
	if agg {
		q.op = "aggregate"
	}
	if q.width > 0 {
		if !agg || len(q.fields) != 2 {
			p.bad = true
		}
		q.op = "window"
	}
	for _, f := range q.fields {
		if agg && (f.src == "value" || f.src == "time") {
			p.bad = true
		}
	}
}
func (p *parser) selectStmt(q *plan) {
	q.explain = p.take("explain")
	p.selectList(q)
	p.want("from")
	q.table = p.ident()
	p.want("where")
	var lower, upper bool
	for !p.bad {
		switch {
		case p.take("tag"):
			if q.tag != "" {
				p.bad = true
			}
			p.want("=")
			q.tag = p.text()
		case p.take("time"):
			op := p.pop()
			if op.k != 'p' {
				p.bad = true
			}
			n, e := timestamp(p.text())
			if e != nil {
				p.bad = true
			}
			switch op.v {
			case ">", ">=":
				if lower {
					p.bad = true
				}
				lower = true
				if op.v == ">" {
					if n == math.MaxInt64 {
						p.bad = true
						return
					}
					n++
				}
				q.lo = n
			case "<", "<=":
				if upper {
					p.bad = true
				}
				upper = true
				if op.v == "<" {
					n--
				}
				q.hi = n
			default:
				p.bad = true
			}
		default:
			part := p.factor(0)
			if q.predicate == nil {
				q.predicate = part
			} else {
				q.predicate = &predicate{cmp: "and", left: q.predicate, right: part}
			}
		}
		if !p.take("and") {
			break
		}
	}
	if q.op == "window" {
		p.want("group")
		p.want("by")
		p.want("time_bucket")
		if p.bucket() != q.width {
			p.bad = true
		}
	}
	desc := false
	if q.op == "range" && p.take("order") {
		p.want("by")
		p.want("time")
		desc = p.take("desc")
		if !desc {
			p.take("asc")
		}
	}
	if p.take("limit") {
		n, e := strconv.ParseInt(string(p.value()), 10, 32)
		if e != nil || n <= 0 {
			p.bad = true
		}
		q.limit = int(n)
	}
	if desc && q.limit == 1 && !lower && !upper && q.predicate == nil {
		q.op = "latest"
	} else if desc || !lower || !upper || q.lo > q.hi {
		p.bad = true
	}
	if q.tag == "" {
		p.bad = true
	}
}
func parseSQL(sql string, params map[string]json.RawMessage, write bool) (plan, error) {
	tokens, e := lex(sql)
	if e != nil {
		return plan{}, e
	}
	p := parser{tokens: tokens, params: params, used: map[string]bool{}}
	var q plan
	if write {
		p.insert(&q)
	} else {
		p.selectStmt(&q)
	}
	p.take(";")
	if p.bad || len(p.tokens) > 0 || len(p.used) != len(params) {
		return plan{}, invalid
	}
	return q, nil
}

type predicate struct {
	cmp         string
	filter      json.RawMessage
	left, right *predicate
}

// Parentheses may only contain value predicates. Table, tag and time
// restrictions remain mandatory top-level conjuncts.
func (p *parser) factor(depth int) *predicate {
	p.terms++
	if depth > 12 || p.terms > 64 || p.bad {
		p.bad = true
		return nil
	}
	if p.take("not") {
		return &predicate{cmp: "not", left: p.factor(depth + 1)}
	}
	if p.take("(") {
		group := func() *predicate {
			v := p.factor(depth + 1)
			for !p.bad && p.take("and") {
				v = &predicate{cmp: "and", left: v, right: p.factor(depth + 1)}
			}
			return v
		}
		v := group()
		for !p.bad && p.take("or") {
			v = &predicate{cmp: "or", left: v, right: group()}
		}
		p.want(")")
		return v
	}
	p.want("value")
	t := p.pop()
	if _, ok := comparisons[t.v]; !ok || t.k != 'p' {
		p.bad = true
	}
	return &predicate{cmp: t.v, filter: p.value()}
}
