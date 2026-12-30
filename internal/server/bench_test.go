package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"math"
)

// Run with a fixed -benchtime=Nx to send identical inputs. The HTTPS client
// reuses a verified connection and prepared request bodies, consuming each
// whole response. Both variants include Sync, excluding login and setup.
func BenchmarkLocalBatch(b *testing.B) {
	for _, write := range []bool{true, false} {
		for _, mode := range []string{"embedded", "TLS", "binary"} {
			if !write && mode == "binary" {
				continue
			}
			remote := mode != "embedded"
			name := map[bool]string{true: "write256", false: "latest32"}[write] + "/" + mode
			b.Run(name, func(b *testing.B) {
				store, e := tsdb.OpenStore(b.TempDir(), tsdb.Options{})
				if e != nil {
					b.Fatal(e)
				}
				defer store.Close()
				p := localapi.Profile{DB: "d", Table: "t", Kind: "float", Token: "bench"}
				h, e := testHandler(store, b.TempDir(), p, true)
				if e != nil {
					b.Fatal(e)
				}
				srv := httptest.NewUnstartedServer(h)
				srv.EnableHTTP2 = true
				srv.StartTLS()
				defer srv.Close()
				db, e := store.Database(p.DB)
				if e != nil {
					b.Fatal(e)
				}
				tags := make([]string, 32)
				for i := range tags {
					tags[i] = fmt.Sprintf("tag%03d", i)
				}
				makeBatch := func(k int) ([]tsdb.Point, []byte) {
					pts := make([]tsdb.Point, 256)
					points := make([]response, len(pts))
					for i := range pts {
						stamp := int64(1700000000000000000) + int64(256*k+i)
						pts[i] = tsdb.Point{Tag: tags[i%32], Timestamp: stamp, Value: float64(k+i) / 10}
						points[i] = response{"tag": pts[i].Tag, "time": strconv.FormatInt(stamp, 10), "value": pts[i].Value}
					}
					if mode == "binary" {
						rows := make([]wire.Row, len(pts))
						for i, v := range pts {
							rows[i] = wire.Row{Tag: v.Tag, Time: v.Timestamp, Bits: math.Float64bits(v.Value)}
						}
						data, e := wire.Encode(nil, wire.Batch{DB: p.DB, Table: p.Table, Kind: p.Kind, Rows: rows})
						if e != nil {
							b.Fatal(e)
						}
						return pts, data
					}
					body, _ := json.Marshal(response{"db": p.DB, "table": p.Table, "points": points})
					return pts, body
				}
				query, _ := json.Marshal(response{"db": p.DB, "table": p.Table, "tags": tags})
				call := func(action string, body []byte) {
					media := "application/json"
					if action == "write" && mode == "binary" {
						action = "batches"
						media = wire.Media
					}
					r, e := http.NewRequest("POST", srv.URL+"/api/v2/"+action, bytes.NewReader(body))
					if e != nil {
						b.Fatal(e)
					}
					r.Header.Set("Authorization", "Bearer "+p.Token)
					r.Header.Set("Content-Type", media)
					resp, e := srv.Client().Do(r)
					if e != nil {
						b.Fatal(e)
					}
					_, e = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					if e != nil || resp.StatusCode != 200 {
						b.Fatal(resp.Status, e)
					}
				}
				pts, body := makeBatch(0)
				call("write", body)
				call("latest", query)
				b.ResetTimer()
				for i := 1; i <= b.N; i++ {
					if write {
						b.StopTimer()
						pts, body = makeBatch(i)
						b.StartTimer()
						if remote {
							call("write", body)
						} else {
							if e := db.WriteFloatBatch(p.Table, pts); e != nil {
								b.Fatal(e)
							}
							if e := db.Sync(); e != nil {
								b.Fatal(e)
							}
						}
					} else if remote {
						call("latest", query)
					} else {
						for _, tag := range tags {
							if _, ok, e := db.QueryLatestFloat(p.Table, tag); e != nil || !ok {
								b.Fatal(e)
							}
						}
					}
				}
				b.StopTimer()
				if write && remote {
					b.ReportMetric(float64(len(body)), "body-B/batch")
				}
			})
		}
	}
}
