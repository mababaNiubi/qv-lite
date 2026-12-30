package server

import (
	"bytes"
	"encoding/json"
	"errors"

	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
)

var invalid = errors.New("invalid data request")

// Avoid silent replacement of malformed UTF-16 escape sequences by encoding/json.
func validText(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' {
			continue
		}
		i++
		if i >= len(b) || b[i] != 'u' {
			continue
		}
		if i+4 >= len(b) {
			return false
		}
		n, err := strconv.ParseUint(string(b[i+1:i+5]), 16, 16)
		if err != nil {
			return false
		}
		i += 4
		if n < 0xd800 || n > 0xdfff {
			continue
		}
		if n >= 0xdc00 || i+6 >= len(b) || string(b[i+1:i+3]) != "\\u" {
			return false
		}
		low, err := strconv.ParseUint(string(b[i+3:i+7]), 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}

type point struct {
	tag       string
	timestamp int64
	bits      uint64
	kind      byte
	str       string
}
type batch struct {
	db, table string
	points    []point
}

var iso = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func timestamp(s string) (int64, error) {
	if len(s) <= 19 {
		n, e := strconv.ParseUint(s, 10, 63)
		return int64(n), e
	}
	if !iso.MatchString(s) {
		return 0, invalid
	}
	t, e := time.Parse(time.RFC3339Nano, s)
	if e != nil || t.Before(time.Unix(0, 0)) || t.After(time.Unix(0, math.MaxInt64)) {
		return 0, invalid
	}
	return t.UnixNano(), nil
}

// Only walk a complete JSON document validated by encoding/json. Avoid allocating
// a Decoder.Token and a map of callbacks per field on the batch path.
type cursor []byte

func (c *cursor) peek() byte {
	for len(*c) > 0 {
		switch (*c)[0] {
		case ' ', '\n', '\r', '\t':
			*c = (*c)[1:]
		default:
			return (*c)[0]
		}
	}
	return 0
}
func (c *cursor) take(b byte) bool {
	if c.peek() != b {
		return false
	}
	*c = (*c)[1:]
	return true
}
func (c *cursor) text() (string, bool) {
	if !c.take('"') {
		return "", false
	}
	raw := *c
	escaped := false
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '\\':
			escaped = true
			i++
		case '"':
			*c = raw[i+1:]
			if !escaped {
				return string(raw[:i]), true
			}
			var v string
			// Escapes, including surrogate pairs, follow JSON rather than Go syntax.
			err := json.Unmarshal(append([]byte{'"'}, raw[:i+1]...), &v)
			return v, err == nil
		}
	}
	return "", false
}
func (c *cursor) name() (string, bool) {
	s, ok := c.text()
	return s, ok && len(s) > 0 && len(s) <= 4096
}

// Both envelopes have exactly three distinct required fields, in any order.
func (c *cursor) fields(names [3]string, read func(int) bool) bool {
	if !c.take('{') {
		return false
	}
	seen := 0
	for i := 0; i < 3; i++ {
		if i > 0 && !c.take(',') {
			return false
		}
		k, ok := c.text()
		if !ok || !c.take(':') {
			return false
		}
		pos := 0
		for pos < 3 && names[pos] != k {
			pos++
		}
		if pos == 3 || seen&(1<<pos) != 0 || !read(pos) {
			return false
		}
		seen |= 1 << pos
	}
	return c.take('}')
}

func (c *cursor) value(p *point) bool {
	switch c.peek() {
	case '"':
		v, ok := c.text()
		p.kind = 's'
		p.str = v
		return ok
	case '{':
		c.take('{')
		key, ok := c.text()
		if !ok || key != "float_bits" || !c.take(':') {
			return false
		}
		v, ok := c.text()
		if !ok || len(v) != 18 || !strings.HasPrefix(v, "0x") || !c.take('}') {
			return false
		}
		n, err := strconv.ParseUint(v[2:], 16, 64)
		p.kind = 'f'
		p.bits = n
		return err == nil
	case 't', 'f':
		p.kind = 'b'
		if bytes.HasPrefix(*c, []byte("true")) {
			p.bits = 1
			*c = (*c)[4:]
			return true
		}
		if bytes.HasPrefix(*c, []byte("false")) {
			*c = (*c)[5:]
			return true
		}
		return false
	default:
		n := bytes.IndexAny(*c, ",} \t\r\n")
		if n < 1 {
			return false
		}
		v, e := strconv.ParseFloat(string((*c)[:n]), 64)
		*c = (*c)[n:]
		p.kind = 'f'
		p.bits = math.Float64bits(v)
		return e == nil
	}
}
func (c *cursor) point(p *point) bool {
	return c.fields([3]string{"tag", "time", "value"}, func(i int) bool {
		switch i {
		case 0:
			v, ok := c.name()
			p.tag = v
			return ok
		case 1:
			v, ok := c.name()
			if !ok {
				return false
			}
			stamp, e := timestamp(v)
			p.timestamp = stamp
			return e == nil
		default:
			return c.value(p)
		}
	})
}
func decode(b []byte, write bool) (batch, error) {
	var q batch
	if !validText(b) || !json.Valid(b) {
		return q, invalid
	}
	list, limit := "tags", localapi.MaxTags
	if write {
		list, limit = "points", localapi.MaxPoints
	}
	c := cursor(b)
	ok := c.fields([3]string{"db", "table", list}, func(i int) bool {
		if i == 0 {
			v, ok := c.name()
			q.db = v
			return ok
		}
		if i == 1 {
			v, ok := c.name()
			q.table = v
			return ok
		}
		if !c.take('[') {
			return false
		}
		for len(q.points) < limit {
			var p point
			if write {
				if !c.point(&p) {
					return false
				}
			} else {
				tag, valid := c.name()
				if !valid {
					return false
				}
				p.tag = tag
			}
			q.points = append(q.points, p)
			if c.take(']') {
				return true
			}
			if !c.take(',') {
				return false
			}
		}
		return false
	})
	if !ok || c.peek() != 0 {
		return batch{}, invalid
	}
	return q, nil
}
