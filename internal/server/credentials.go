package server

import (
	"crypto/rand"
	"crypto/subtle"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

var username = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

func (s *Server) credentials(o reply, admin bool, op, hash string, b []byte) {
	var name, password, next, code string
	var ok bool
	switch op {
	case "POST login":
		var q struct{ Username, Password string }
		ok = parse(b, &q)
		name, password = q.Username, q.Password
	case "POST password":
		var q struct {
			Current string `json:"current_password"`
			New     string `json:"new_password"`
		}
		who, valid := s.identity(hash, admin)
		if !valid || who.key != nil {
			o.fail(403, "FORBIDDEN")
			return
		}
		ok = parse(b, &q)
		name, password, next = who.name, q.Current, q.New
	case "POST bootstrap":
		if s.current.Load().Setup == "" {
			o.fail(404, "NOT_FOUND")
			return
		}
		var q struct {
			Username, Password string
			Code               string `json:"setup_code"`
		}
		ok = parse(b, &q)
		name, code, next = q.Username, q.Code, q.Password
	case "POST activate":
		var q struct {
			Username, Password string
			Code               string `json:"activation_code"`
		}
		ok = parse(b, &q)
		name, code, next = q.Username, q.Code, q.Password
	}
	if !ok || !username.MatchString(name) || len(password) > 512 || len(code) > 128 {
		o.fail(400, "INVALID_REQUEST")
		return
	}
	if op != "POST login" && (!goodPassword(next, name) || next == password) {
		o.fail(422, "PASSWORD_POLICY")
		return
	}
	bucket := name
	if op == "POST bootstrap" {
		bucket = "!setup"
	}
	if !s.admitLogin(bucket, admin) {
		o.fail(429, "LOGIN_LIMIT")
		return
	}
	select {
	case s.hashSlots <- struct{}{}:
		defer func() { <-s.hashSlots }()
	default:
		o.fail(429, "LOGIN_LIMIT")
		return
	}
	p := s.current.Load()
	a := p.Users[name]
	valid := a != nil && a.Enabled && (a.Kind == "admin") == admin && a.Kind != "service"
	now := time.Now().Unix()
	switch op {
	case "POST bootstrap":
		valid = admin && p.Deadline > now && verifyCode(p.Setup, code)
	case "POST activate":
		valid = valid && a.Deadline > now && verifyCode(a.Activation, code)
	default:
		salt, expected := make([]byte, 16), make([]byte, 32)
		if valid && len(a.Verifier) == 32 {
			salt, expected = a.Salt, a.Verifier
		} else {
			valid = false
		}
		valid = subtle.ConstantTimeCompare(hashPassword(password, salt), expected) == 1 && valid
	}
	if !valid {
		if op == "POST login" {
			s.obs.loginsFailed.Add(1)
		}
		s.access.add(o.id, name, op, 401)
		o.fail(401, "UNAUTHORIZED")
		return
	}
	if op == "POST login" {
		if s.current.Load() != p {
			o.fail(409, "RETRY_LOGIN")
			return
		}
		token := s.issue(name, a)
		if token == "" {
			o.fail(429, "SESSION_LIMIT")
			return
		}
		s.access.add(o.id, name, op, 200)
		o.send(200, response{"token_type": "Bearer", "access_token": token, "expires_in": 900})
		return
	}
	salt := make([]byte, 16)
	rand.Read(salt)
	verifier := hashPassword(next, salt)
	s.edit.Lock()
	defer s.edit.Unlock()
	if s.current.Load() != p || s.failed.Load() {
		o.fail(409, "STATE_CHANGED")
		return
	}
	if op == "POST password" {
		if _, ok := s.identity(hash, admin); !ok {
			o.fail(401, "UNAUTHORIZED")
			return
		}
	}
	n := s.clone()
	if op == "POST bootstrap" {
		n.Setup = ""
		n.Deadline = 0
		n.Users[name] = newAccount("admin")
	}
	n.Users[name].setPassword(salt, verifier)
	n.record(name, op, name)
	if s.publish(n) != nil {
		o.fail(503, "COMMIT_UNKNOWN")
		return
	}
	if op == "POST bootstrap" {
		close(s.ready)
		_ = os.Remove(filepath.Join(s.dir, "setup.code"))
	}
	o.send(204, nil)
}
