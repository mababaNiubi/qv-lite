package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Counters read by the periodic reporter, without touching any cold tables.
type Alerts struct {
	Quota, Overload, Stalls, Unknown, SyncErrors, AuthThrottled, CloseErrors uint64
}

func (s *Server) Alerts() Alerts {
	m := &s.obs
	var refused uint64
	for i := range m.calls {
		refused += m.calls[i].rejected.Load()
	}
	return Alerts{m.limited.Load(), refused, m.stalls.Load(), m.unknown.Load(), s.commits.failures.Load(), m.throttled.Load(), m.closeErrors.Load()}
}

// Invoked only after management session validation. No policy editor lock
// is held during diagnostics. Recheck the session before releasing results.
func (s *Server) monitorAction(o reply, r *http.Request, op, hash string, b []byte) bool {
	var result response
	switch op {
	case "GET metrics":
		result = s.metrics()
	case "POST cancel":
		var q struct{ ID string }
		if !parse(b, &q) || q.ID == "" {
			o.fail(400, "INVALID_REQUEST")
			break
		}
		if !s.cancelQuery(q.ID) {
			o.fail(404, "NOT_RUNNING")
			break
		}
		s.access.add(o.id, o.actor, "cancel "+q.ID, 200)
		result = response{"cancel_requested": q.ID}
	case "POST stats":
		var q struct{ DB, Table string }
		if !parse(b, &q) || q.DB == "" || q.Table == "" {
			o.fail(400, "INVALID_REQUEST")
			break
		}
		d, e := s.metadataDB(q.DB)
		if e != nil {
			catalogError(o, e)
			break
		}
		defer s.gov.unpin(q.DB)
		stats, e := d.Stats(q.Table)
		if e != nil {
			catalogError(o, e)
			break
		}
		result = response{"db": q.DB, "table": q.Table, "stats": stats}
	case "GET disk":
		select {
		case s.obs.disk <- struct{}{}:
			defer func() { <-s.obs.disk }()
		default:
			o.fail(429, "BUSY")
			return true
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		var d inventory
		if err := d.walk(ctx, filepath.Join(s.dir, "data"), false, 0); err != nil {
			o.fail(503, "INVENTORY_INCOMPLETE")
			break
		}
		result = response{"data": d, "free_bytes": s.freeBytes.Load()}
	default:
		return false
	}
	if result != nil {
		if _, ok := s.identity(hash, true); !ok {
			o.fail(403, "FORBIDDEN")
			return true
		}
		o.send(200, result)
	}
	return true
}

// File lengths, including obsolete files that have not yet been collected.
// A live traversal has no snapshot guarantee. Never follow links.
type inventory struct {
	Files     int   `json:"files"`
	WAL       int64 `json:"wal_bytes"`
	Archive   int64 `json:"archive_bytes"`
	Temporary int64 `json:"temporary_bytes"`
	Other     int64 `json:"other_bytes"`
}

func (d *inventory) walk(ctx context.Context, path string, wal bool, depth int) error {
	if depth > 32 {
		return errors.New("directory too deep")
	}
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(128)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if e = ctx.Err(); e != nil {
				return e
			}
			name := entry.Name()
			if entry.IsDir() {
				if e = d.walk(ctx, filepath.Join(path, name), wal || name == "wal", depth+1); e != nil {
					return e
				}
				continue
			}
			info, e := entry.Info()
			if e != nil {
				return e
			}
			if !info.Mode().IsRegular() {
				return errors.New("unexpected file")
			}
			d.Files++
			switch {
			case strings.HasSuffix(name, ".tmp"):
				d.Temporary += info.Size()
			case wal:
				d.WAL += info.Size()
			case strings.HasSuffix(name, ".qvp"):
				d.Archive += info.Size()
			default:
				d.Other += info.Size()
			}
		}
	}
}
