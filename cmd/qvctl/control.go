package main

import (
	"bufio"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"golang.org/x/term"
)

const help = `qvctl -profile client.json [options] command [arguments]
  health | ready | cert-info (local, no credentials)
  bootstrap USER SETUP_FILE | activate USER CODE_FILE | login USER | logout | password | me
  databases | tables DB | describe DB TABLE
  range TAG START END | aggregate TAG START END FN | window TAG START END FN EVERY
  sql "SELECT ..." | insert "INSERT ..." (or read SQL from stdin)
  write TAG TIME VALUE | batch < points.json | latest TAG...
  -admin: metrics | watch [SECONDS [COUNT]] | stats DB TABLE | disk | cancel REQUEST_ID
          status | audit | users | permissions USER | keys
          user-add USER person|admin|service | enable USER | disable USER | reset USER | user-delete USER
          grant|revoke USER DB TABLE select|insert|both
          grant-db|revoke-db USER DB select|insert|both
          key-add USER NAME DB TABLE select|insert|both DAYS | key-delete ID
          db-create DB | table-create DB TABLE KIND [PRECISION | FIELDS_FILE]
          fields-add DB TABLE REVISION FIELDS_FILE
`

type argsMap = map[string]any

func execute() error {
	profile := flag.String("profile", os.Getenv("QV_PROFILE"), "trusted client.json (or QV_PROFILE)")
	admin := flag.Bool("admin", false, "use the management listener")
	session := flag.String("session", "", "custom session file")
	key := flag.String("key", "", "read a service key file instead of a session")
	dest := flag.String("out", "", "new file for an activation code or service key")
	revision := flag.Uint64("revision", 0, "expected policy revision (default: fetch first)")
	db := flag.String("db", "", "override data database")
	table := flag.String("table", "", "override data table")
	kind := flag.String("kind", "", "single write type: float, int, string or bool")
	flag.Usage = func() { fmt.Fprint(os.Stderr, help); flag.PrintDefaults() }
	page := flag.Int("page-size", 0, "query rows per page (1..4096)")
	cursor := flag.String("cursor", "", "continue a query")
	params := flag.String("params", "", "SQL parameters JSON file")
	flag.Parse()
	if *profile == "" || flag.NArg() == 0 {
		flag.Usage()
		return errors.New("profile and command required")
	}
	profileData, err := localapi.Load(*profile)
	if err != nil {
		return err
	}
	p := connection{Profile: profileData}
	if *db != "" {
		p.DB = *db
	}
	if *table != "" {
		p.Table = *table
	}
	if *kind != "" {
		p.Kind = *kind
	}
	cmd := flag.Arg(0)
	if cmd == "health" || cmd == "ready" || cmd == "cert-info" {
		if flag.NArg() != 1 {
			return errors.New("unexpected arguments")
		}
		if cmd == "cert-info" {
			block, _ := pem.Decode([]byte(p.Certificate))
			if block == nil {
				return errors.New("invalid certificate")
			}
			cert, e := x509.ParseCertificate(block.Bytes)
			if e != nil {
				return e
			}
			return json.NewEncoder(os.Stdout).Encode(map[string]any{"expires": cert.NotAfter, "valid_now": !time.Now().Before(cert.NotBefore) && time.Now().Before(cert.NotAfter), "data": p.Address(false), "admin": p.Address(true), "sha256": fmt.Sprintf("%x", sha256.Sum256(cert.Raw))})
		}
		path := "/livez"
		if cmd == "ready" {
			path = "/readyz"
		}
		_, status, e := exchange(p.Address(true), p, "GET", path, nil)
		if e != nil {
			return e
		}
		if status != 204 {
			return fmt.Errorf("%s: HTTP %d", cmd, status)
		}
		fmt.Println("OK")
		return nil
	}
	a := flag.Args()[1:]
	if cmd == "bootstrap" {
		*admin = true
	}
	addr, prefix := p.Address(false), "/api/v2/"
	if *admin {
		addr, prefix = p.Address(true), "/admin/v2/"
	}
	public := cmd == "bootstrap" || cmd == "activate" || cmd == "login"
	sum := sha256.Sum256([]byte(p.Certificate + addr))
	binding := fmt.Sprintf("qv1:%x:", sum[:12])
	if *session == "" {
		root, e := os.UserConfigDir()
		if e != nil {
			return e
		}
		dir := filepath.Join(root, "qvctl")
		if e = os.MkdirAll(dir, 0700); e != nil {
			return e
		}

		*session = filepath.Join(dir, fmt.Sprintf("%x.session", sum[:12]))
	}
	if *key != "" && (*admin || public || cmd == "logout" || cmd == "password") {
		return errors.New("service keys only support data operations")
	}
	if !public {
		path := *session
		if *key != "" {
			path = *key
		}
		p.token, err = readSecret(path)
		if err == nil && *key == "" {
			if !strings.HasPrefix(p.token, binding) {
				return errors.New("session does not match instance or listener")
			}
			p.token = strings.TrimPrefix(p.token, binding)
		}
		if err != nil {
			return fmt.Errorf("credential required: %w", err)
		}
	}
	if cmd == "write" || cmd == "batch" || cmd == "latest" {
		if *admin {
			return errors.New("use a data login")
		}
		return call(addr, p, flag.Args(), os.Stdin, os.Stdout)
	}
	rejected := false
	expected := 0
	send := func(method, path string, q argsMap) ([]byte, error) {
		var payload []byte
		if method != "GET" {
			var e error
			payload, e = json.Marshal(q)
			if e != nil {
				return nil, e
			}
		}
		raw, status, e := exchange(addr, p, method, prefix+path, payload)
		if e != nil {
			return nil, e
		}
		if status != 200 && status != 204 {
			var failure struct{ Outcome string }
			rejected = json.Unmarshal(raw, &failure) == nil && failure.Outcome == "rejected" && status >= 400
			return nil, fmt.Errorf("HTTP %d: %s", status, raw)
		}
		return raw, nil
	}
	method, path, q := "POST", cmd, argsMap{}
	bad := errors.New("invalid arguments, see qvctl -h")
	needRevision, output := false, false
	stdin := bufio.NewReader(os.Stdin)
	password := func(label string) (string, error) {
		fmt.Fprint(os.Stderr, label, ": ")
		if term.IsTerminal(int(os.Stdin.Fd())) {
			b, e := term.ReadPassword(int(os.Stdin.Fd()))
			fmt.Fprintln(os.Stderr)
			return string(b), e
		}
		line, e := stdin.ReadString('\n')
		if e == io.EOF && len(line) > 0 {
			e = nil
		}
		return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), e
	}
	switch cmd {
	case "range", "aggregate", "window", "sql", "insert":
		if *admin && cmd != "sql" {
			return errors.New("data session required")
		}
		q["db"] = p.DB
		if *page != 0 {
			q["page_size"] = *page
		}
		if *cursor != "" {
			q["cursor"] = *cursor
		}
		if cmd == "sql" || cmd == "insert" {
			if *admin && *revision > 0 {
				q["revision"] = *revision
			}
			path = "sql"
			if len(a) > 1 {
				return bad
			}
			if len(a) == 0 {
				data, e := io.ReadAll(io.LimitReader(os.Stdin, 32769))
				if e != nil || len(data) > 32768 {
					return bad
				}
				q["sql"] = string(data)
			} else {
				q["sql"] = a[0]
			}
			if cmd == "insert" {
				q["mode"] = "write"
				expected = insertRows(q["sql"].(string))
				if expected < 1 {
					return bad
				}
			}
			if *params != "" {
				raw, e := os.ReadFile(*params)
				if e != nil {
					return e
				}
				q["params"] = json.RawMessage(raw)
			}
		} else {
			path = "query"
			if len(a) != map[string]int{"range": 3, "aggregate": 4, "window": 5}[cmd] {
				return bad
			}
			q["op"], q["table"], q["tag"], q["start"], q["end"] = cmd, p.Table, a[0], a[1], a[2]
			if len(a) >= 4 {
				q["fn"] = a[3]
			}
			if len(a) == 5 {
				q["every"] = a[4]
			}
		}
	case "login", "bootstrap", "activate":
		if cmd == "login" && len(a) != 1 || cmd != "login" && len(a) != 2 {
			return bad
		}
		q["username"] = a[0]
		if cmd != "login" {
			code, e := readSecret(a[1])
			if e != nil {
				return e
			}
			field := "activation_code"
			if cmd == "bootstrap" {
				field = "setup_code"
			}
			q[field] = code
		}
		q["password"], err = password("Password")
	case "password":
		if len(a) != 0 {
			return bad
		}
		q["current_password"], err = password("Current password")
		if err == nil {
			q["new_password"], err = password("New password")
		}
	case "logout":
		if len(a) != 0 {
			return bad
		}
	case "watch", "metrics", "disk", "stats", "cancel":
		if !*admin {
			return errors.New("management login required (-admin)")
		}
		switch cmd {
		case "watch":
			return watch(a, func() ([]byte, error) {
				token, e := readSecret(*session)
				if e != nil || !strings.HasPrefix(token, binding) {
					return nil, errors.New("session changed or missing")
				}
				p.token = strings.TrimPrefix(token, binding)
				return send("GET", "metrics", nil)
			}, os.Stdout)
		case "metrics", "disk":
			if len(a) != 0 {
				return bad
			}
			method = "GET"
		case "stats":
			if len(a) != 2 {
				return bad
			}
			q["db"], q["table"] = a[0], a[1]
		case "cancel":
			if len(a) != 1 {
				return bad
			}
			q["id"] = a[0]
		}
	case "me", "status", "audit", "users", "keys", "databases":
		if len(a) != 0 {
			return bad
		}
		method = "GET"
	case "tables", "db-create":
		if len(a) != 1 {
			return bad
		}
		path = "list-tables"
		if cmd == "db-create" {
			path = "databases"
		}
		q["db"] = a[0]
	case "describe":
		if len(a) != 2 {
			return bad
		}
		q["db"], q["table"] = a[0], a[1]
	case "table-create", "fields-add":
		if len(a) < 3 || len(a) > 4 {
			return bad
		}
		path = "tables"
		q["db"], q["table"] = a[0], a[1]
		if cmd == "fields-add" {
			if len(a) != 4 {
				return bad
			}
			path = "fields"
			q["revision"], err = strconv.ParseUint(a[2], 10, 32)
		} else {
			q["kind"] = a[2]
		}
		if len(a) == 4 {
			if path == "tables" && a[2] == "float" {
				q["precision"], err = strconv.Atoi(a[3])
			} else {
				raw, e := os.ReadFile(a[3])
				if e != nil {
					return e
				}
				q["fields"] = json.RawMessage(raw)
			}
		}
	case "user-add":
		if len(a) != 2 {
			return bad
		}
		path = "users"
		q["username"], q["kind"] = a[0], a[1]
		output = a[1] != "service"
	case "permissions", "enable", "disable", "reset", "user-delete":
		if len(a) != 1 {
			return bad
		}
		q["username"] = a[0]
		needRevision = cmd != "permissions"
		switch cmd {
		case "enable", "disable":
			method, path = "PATCH", "users"
			q["enabled"] = cmd == "enable"
		case "user-delete":
			method, path = "DELETE", "users"
		case "reset":
			output = true
		}
	case "grant", "revoke", "grant-db", "revoke-db":
		path = "grants"
		needRevision = true
		if strings.HasPrefix(cmd, "revoke") {
			method = "DELETE"
		}
		if strings.HasSuffix(cmd, "-db") {
			if len(a) != 3 {
				return bad
			}
			q["scope"] = "database"
		} else {
			if len(a) != 4 {
				return bad
			}
			q["table"] = a[2]
		}
		q["username"], q["db"], q["action"] = a[0], a[1], a[len(a)-1]
	case "key-add":
		if len(a) != 6 {
			return bad
		}
		path = "keys"
		needRevision = true
		output = true
		q["username"], q["name"], q["db"], q["table"], q["action"] = a[0], a[1], a[2], a[3], a[4]
		q["days"], err = strconv.Atoi(a[5])
	case "key-delete":
		if len(a) != 1 {
			return bad
		}
		needRevision = true
		method, path = "DELETE", "keys"
		q["id"] = a[0]
	default:
		return bad
	}
	if err != nil {
		return err
	}
	if needRevision {
		if *revision == 0 {
			raw, e := send("GET", "status", nil)
			if e != nil {
				return e
			}
			var v struct{ Revision uint64 }
			if json.Unmarshal(raw, &v) != nil || v.Revision == 0 {
				return errors.New("missing revision")
			}
			*revision = v.Revision
		}
		q["revision"] = *revision
	}
	if output {
		if *dest == "" {
			return errors.New("specify -out FILE before the command to receive the secret")
		}
		if _, e := os.Lstat(*dest); !os.IsNotExist(e) {
			return errors.New("output must be a new file")
		}
	}
	raw, err := send(method, path, q)
	if cmd == "insert" {
		if err != nil {
			if rejected {
				return err
			}
			return uncertain(expected, err)
		}
		var receipt struct {
			Outcome string
			Written int
		}
		if json.Unmarshal(raw, &receipt) != nil || receipt.Outcome != "durable" || receipt.Written != expected {
			return uncertain(1, errors.New("invalid receipt"))
		}
	}
	if err != nil {
		return err
	}
	if cmd == "login" || output {
		var res map[string]json.RawMessage
		if json.Unmarshal(raw, &res) != nil {
			return errors.New("invalid credential response")
		}
		field := "access_token"
		if output && cmd != "key-add" {
			field = "activation_code"
		}
		var token string
		if json.Unmarshal(res[field], &token) != nil || token == "" {
			return errors.New("missing credential")
		}
		if cmd == "login" {
			err = saveSession(*session, binding, token)
		} else {
			err = createSecret(*dest, token)
		}
		if err != nil {
			return fmt.Errorf("server committed but credential was not saved: %w", err)
		}
		delete(res, field)
		return json.NewEncoder(os.Stdout).Encode(res)
	}
	if cmd == "password" || cmd == "logout" {
		if current, _ := readSecret(*session); current != binding+p.token {
			return errors.New("session changed during request")
		}
		if e := os.Remove(*session); e != nil && !os.IsNotExist(e) {
			return e
		}
	}
	if len(raw) == 0 {
		fmt.Println("OK")
		return nil
	}
	_, err = os.Stdout.Write(raw)
	return err
}
func readSecret(file string) (string, error) {
	b, e := os.ReadFile(file)
	if e != nil {
		return "", e
	}
	s := strings.TrimSpace(string(b))
	if len(s) < 16 || len(s) > 128 || strings.ContainsAny(s, "\r\n") {
		return "", errors.New("invalid credential file")
	}
	return s, nil
}
func createSecret(path, s string) error {
	f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	_, e = f.WriteString(s)
	return errors.Join(e, f.Sync(), f.Close())
}
func saveSession(path, binding, s string) error {
	if _, e := os.Lstat(path); e == nil {
		previous, err := readSecret(path)
		if err != nil || !strings.HasPrefix(previous, binding) {
			return errors.New("refusing to replace unrelated file")
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".session-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	_, e = f.WriteString(binding + s)
	if e = errors.Join(e, f.Close()); e != nil {
		return e
	}
	return os.Rename(f.Name(), path)
}

// INSERT always has one column list followed by one parenthesized tuple
// per row. Ignore quoted identifiers and literals, including doubled quotes.
func insertRows(sql string) int {
	n, depth := -1, 0
	var quote byte
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(sql) && sql[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
		case '(':
			if depth == 0 {
				n++
			}
			depth++
		case ')':
			depth--
			if depth < 0 {
				return -1
			}
		}
	}
	if quote != 0 || depth != 0 {
		return -1
	}
	return n
}
