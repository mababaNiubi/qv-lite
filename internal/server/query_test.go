package server

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestQueryAndSQL(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("reader")
	g := response{"username": "reader", "db": "main", "table": "a", "action": "both"}
	f.manage("POST grants", g, 200)
	sql := func(text string, code int) response {
		return f.req(false, token, "POST sql", response{"db": "main", "sql": text}, code)
	}
	stmt := response{"db": "main", "mode": "write", "sql": "INSERT INTO a(tag,time,value) VALUES ('x','0',0),('x','1',1),('x','2',2),('x','3',3),('x','4',4),('x','5',5)"}
	if m := f.req(false, token, "POST sql", stmt, 200); m["outcome"] != "durable" || m["written"] != float64(6) {
		t.Fatal(m)
	}
	q := response{"db": "main", "table": "a", "tag": "x", "start": "1", "end": "5", "page_size": 2}
	get := func() response { return f.req(false, token, "POST query", q, 200) }
	check := func(m response, want string) {
		t.Helper()
		v, _ := json.Marshal(m["rows"])
		if string(v) != want {
			t.Fatalf("%s != %s", v, want)
		}
	}
	first := get()
	check(first, `[["1970-01-01T00:00:00.000000001Z",1],["1970-01-01T00:00:00.000000002Z",2]]`)
	q["cursor"] = first["next_cursor"]
	second := get()
	check(second, `[["1970-01-01T00:00:00.000000003Z",3],["1970-01-01T00:00:00.000000004Z",4]]`)
	if second["next_cursor"] != nil {
		t.Fatal(second)
	}
	q["end"] = "4"
	f.req(false, token, "POST query", q, 410)
	q["end"] = "5"
	q["cursor"] = "broken"
	f.req(false, token, "POST query", q, 410)
	delete(q, "cursor")
	q["op"] = "window"
	q["fn"] = "sum"
	q["every"] = "2ns"
	first = get()
	check(first, `[["1970-01-01T00:00:00.000000000Z",1,"1"],["1970-01-01T00:00:00.000000002Z",5,"2"]]`)
	q["cursor"] = first["next_cursor"]
	check(get(), `[["1970-01-01T00:00:00.000000004Z",4,"1"]]`)
	delete(q, "cursor")
	delete(q, "every")
	q["op"] = "aggregate"
	q["fn"] = "avg"
	q["filter"] = response{"op": ">", "value": 2}
	check(get(), `[[3.5]]`)
	suffix := " FROM a WHERE tag='x' AND time >= '1' AND time < '5'"
	check(sql("SELECT count(*), first(value), last(value), min(value), max(value), sum(value), avg(value)"+suffix, 200), `[["4",1,4,1,4,10,2.5]]`)
	check(sql("SELECT value AS v"+suffix+" AND (value < 2 OR NOT value < 4) ORDER BY time ASC LIMIT 2", 200), `[[1],[4]]`)
	check(sql("SELECT time_bucket('2ns', time) AS bucket, AVG(value) AS mean"+suffix+" GROUP BY time_bucket('2ns', time)", 200), `[["1970-01-01T00:00:00.000000000Z",1],["1970-01-01T00:00:00.000000002Z",2.5],["1970-01-01T00:00:00.000000004Z",4]]`)
	check(sql("SELECT value FROM a WHERE tag='x' ORDER BY time DESC LIMIT 1", 200), `[[5]]`)
	check(sql("SELECT COUNT(*),avg(value)"+suffix+" AND value > 99", 200), `[["0",null]]`)
	sql("EXPLAIN SELECT value"+suffix, 200)
	check(sql("SHOW SERIES FROM a LIMIT 10", 200), `[["x"]]`)
	sql("SHOW SERIES FROM denied LIMIT 10", 403)
	sql("SELECT value FROM denied where tag='x' and time>='1' and time<'2'", 403)
	f.req(false, token, "POST sql", response{"db": "main", "sql": "select value from a where tag=$tag and time >= $start and time < $end", "params": response{"tag": "x", "start": "1", "end": "2"}}, 200)
	for _, text := range []string{"SELECT value" + suffix + ";DROP TABLE a", "SELECT value FROM other.a WHERE tag='x'", "SELECT value" + suffix + " OR value=1", "SELECT value" + suffix + " LIMIT 0", "INSERT INTO a(tag,time,value) VALUES ('x','1',1)", "SELECT value" + suffix + " AND value=$missing", "SELECT value" + suffix + " AND " + strings.Repeat("not ", 30) + "value=1"} {
		sql(text, 400)
	}
	g["action"] = "insert"
	f.manage("DELETE grants", g, 200)
	f.req(false, token, "POST sql", stmt, 403)
	g["action"] = "select"
	f.manage("DELETE grants", g, 200)
	q["cursor"] = first["next_cursor"]
	f.req(false, token, "POST query", q, 403)
}
func FuzzSQL(f *testing.F) {
	f.Add("select value from t where tag='x' and time >= '1' and time < '2'", false)
	f.Add("insert into t(tag,time,value) values('x','1',1)", true)
	f.Fuzz(func(t *testing.T, s string, w bool) {
		p, e := parseSQL(s, nil, w)
		if e == nil && (p.table == "" || w != (len(p.points) > 0) || !w && (p.tag == "" || len(p.fields) == 0)) {
			t.Fatal("missing bounds")
		}
	})
}

func TestSQLCatalogAndLimits(t *testing.T) {
	f := fixtureFor(t)
	adminSQL := func(sql string, rev uint64, code int) response {
		return f.req(true, f.admin, "POST sql", response{"sql": sql, "db": "main", "revision": rev}, code)
	}
	adminSQL("CREATE TABLE meter (value INT64)", 0, 200)
	u := f.person("agent")
	adminSQL("GRANT SELECT, INSERT ON main.meter TO agent", 1, 409)
	adminSQL("GRANT SELECT, INSERT ON main.meter TO agent", f.s.current.Load().Revision, 200)
	exec := func(sql string, code int) response {
		return f.req(false, u, "POST sql", response{"sql": sql, "db": "main"}, code)
	}
	exec("CREATE TABLE nope (value INT64)", 400)
	exec("SHOW GRANTS FOR agent", 400)
	exec("SHOW TABLES", 200)
	exec("DESCRIBE meter", 200)
	exec("DESCRIBE a", 403)
	adminSQL("select value from meter where tag='x' order by time desc limit 1", 0, 400)
	f.req(false, u, "POST sql", response{"db": "main", "mode": "write", "sql": "insert into meter(tag,time,value) values($tag,$at,$v)", "params": response{"tag": "a' OR 1=1", "at": "1", "v": "9007199254740993"}}, 200)
	text := "select min(value),max(value) from meter where tag='a'' OR 1=1' and time >= '1' and time <= '1' and value > 9007199254740992"
	result := exec(text, 200)
	raw, _ := json.Marshal(result["rows"])
	if string(raw) != `[["9007199254740993","9007199254740993"]]` {
		t.Fatal(result)
	}
	for range cap(f.s.querySlots) {
		f.s.querySlots <- struct{}{}
	}
	exec(text, 429)
	for len(f.s.querySlots) > 0 {
		<-f.s.querySlots
	}
	adminSQL("REVOKE SELECT ON main.meter FROM agent", f.s.current.Load().Revision, 200)
	exec(text, 403)
}
func TestSQLCursor(t *testing.T) {
	f := fixtureFor(t)
	u := f.person("person")
	g := response{"username": "person", "db": "main", "table": "a", "action": "both"}
	f.manage("POST grants", g, 200)
	f.req(false, u, "POST sql", response{"db": "main", "mode": "write", "sql": "insert into a(tag,time,value) values('x','0',1),('x','1',2),('x','2',3),('x','3',4)"}, 200)
	b := response{"db": "main", "sql": "select value from a where tag='x' and time>='0' and time<'4' limit 3", "page_size": 2}
	res := f.req(false, u, "POST sql", b, 200)
	b["cursor"] = res["next_cursor"]
	res = f.req(false, u, "POST sql", b, 200)
	if len(res["rows"].([]any)) != 1 || res["next_cursor"] != nil {
		t.Fatal(res)
	}
	other := f.login(false, "person", pass)
	f.req(false, other, "POST sql", b, 410)
	f.manage("DELETE grants", g, 200)
	f.req(false, u, "POST sql", b, 403)
}
