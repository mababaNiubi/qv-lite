package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/server"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/qv-lite/tsdb/disk"
)

type config struct {
	Limits            server.Limits `json:"limits"`
	ShutdownSeconds   int           `json:"shutdown_seconds"`
	ReserveMiB        int64         `json:"reserve_mib"`
	MaxResidentTables int           `json:"max_resident_tables"`
	MemtableMiB       int64         `json:"store_memtable_mib"`
	CacheMiB          int           `json:"store_frame_cache_mib"`
}

var defaults = config{Limits: server.Limits{IdleSeconds: 600}, ShutdownSeconds: 30, ReserveMiB: 256}

func readConfig(dir string) (config, error) {
	c := defaults
	f, e := os.Open(filepath.Join(dir, "server.json"))
	if os.IsNotExist(e) {
		return c, nil
	}
	if e != nil {
		return c, e
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	target := &c
	if e = dec.Decode(&target); e != nil {
		return c, e
	}
	if target == nil || dec.Decode(new(any)) != io.EOF || c.ShutdownSeconds < 1 || c.ShutdownSeconds > 3600 || c.ReserveMiB < 0 || c.ReserveMiB > 1<<40 || c.MemtableMiB < 0 || c.MemtableMiB > 1<<40 || c.MaxResidentTables < 0 || c.CacheMiB < 0 || c.CacheMiB > int(^uint(0)>>1)>>20 {
		return c, errors.New("invalid server.json limits")
	}
	return c, c.Limits.Validate()
}
func openExisting(dir string, c config) (*tsdb.Store, error) {
	path := filepath.Join(dir, "data")
	if st, e := os.Stat(filepath.Join(path, "CATALOG")); e != nil {
		return nil, e
	} else if !st.Mode().IsRegular() {
		return nil, errors.New("invalid CATALOG")
	}
	return tsdb.OpenStore(path, tsdb.Options{TableIdleTimeout: time.Duration(c.Limits.TableIdleSeconds) * time.Second, MaxResidentTables: c.MaxResidentTables, StoreMemtableBytes: c.MemtableMiB << 20, StoreFrameCacheBytes: c.CacheMiB << 20})
}
func startMonitor(ctx context.Context, s *server.Server, dir string, c config, expiry time.Time) {
	var blocked, warned bool
	check := func() {
		free, e := freeSpace(filepath.Join(dir, "data"))
		low := c.ReserveMiB > 0 && (e != nil || free < uint64(c.ReserveMiB)<<20)
		s.SetStorage(free, low)
		if low != blocked {
			log.Printf("storage writes_blocked=%v free_bytes=%d error=%v", low, free, e)
			blocked = low
		}
		if !warned && time.Until(expiry) < 30*24*time.Hour {
			log.Printf("TLS certificate expires %s; schedule offline -rotate-cert", expiry.UTC())
			warned = true
		}
	}
	check()
	go func() {
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				check()
			}
		}
	}()
}
func writeNew(path string, data []byte) error {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	_, e = f.Write(data)
	return errors.Join(e, f.Sync(), f.Close())
}

// Stage under the same parent. Never merge with or replace an existing instance.
func stage(dest string, nested bool, build func(string) error) error {
	dest = filepath.Clean(dest)
	if _, e := os.Lstat(dest); !os.IsNotExist(e) {
		return errors.New("destination must be new")
	}
	parent := filepath.Dir(dest)
	tmp, e := os.MkdirTemp(parent, ".qv-stage-")
	if e != nil {
		return e
	}
	defer os.RemoveAll(tmp)
	if e = build(tmp); e != nil {
		return e
	}
	if nested {
		tmp = filepath.Join(tmp, "instance")
	}
	if e = disk.SyncDir(tmp); e != nil {
		return e
	}
	if _, e = os.Lstat(dest); !os.IsNotExist(e) {
		return errors.New("destination appeared during operation")
	}
	if e = os.Rename(tmp, dest); e != nil {
		return e
	}
	return disk.SyncDir(parent)
}
func initialize(dest, db, table, kind string, port, admin uint16) error {
	if port == admin {
		return errors.New("ports must differ")
	}
	return stage(dest, true, func(tmp string) (err error) {
		dir := filepath.Join(tmp, "instance")
		if err = localapi.Create(dir, db, table, kind, port, admin); err != nil {
			return err
		}
		raw, _ := json.MarshalIndent(defaults, "", "  ")
		if err = writeNew(filepath.Join(dir, "server.json"), raw); err != nil {
			return err
		}
		st, err := tsdb.OpenStore(filepath.Join(dir, "data"), tsdb.Options{})
		if err != nil {
			return err
		}
		d, err := st.CreateDatabase(db)
		if err == nil {
			err = d.CreateTable(table, tsdb.TableKind(kind))
		}
		if err == nil {
			_, err = server.Open(st, dir, db, true)
		}
		if err = errors.Join(err, st.Close()); err != nil {
			return err
		}
		return nil
	})
}
func loadPair(dir string, p localapi.Profile) (tls.Certificate, *x509.Certificate, error) {
	key, e := os.ReadFile(filepath.Join(dir, p.KeyName()))
	if e != nil {
		return tls.Certificate{}, nil, e
	}
	pair, e := tls.X509KeyPair([]byte(p.Certificate), key)
	if e != nil {
		return pair, nil, e
	}
	leaf, e := x509.ParseCertificate(pair.Certificate[0])
	if e == nil {
		e = leaf.VerifyHostname("127.0.0.1")
	}
	return pair, leaf, e
}

// The profile is the only publication point. Keep the previous key until
// both the new key and the replacement profile have been committed.
func rotateCertificate(dir string, p localapi.Profile) error {
	old := p.KeyName()
	crt, key, e := localapi.Certificate(time.Now())
	if e != nil {
		return e
	}
	p.KeyID = localapi.NewKeyID()
	p.Certificate = crt
	if e = writeNew(filepath.Join(dir, p.KeyName()), key); e != nil {
		return e
	}
	if e = disk.SyncDir(dir); e != nil {
		return e
	}
	if _, _, e = loadPair(dir, p); e != nil {
		return e
	}
	raw, _ := json.MarshalIndent(p, "", "  ")
	tmp := filepath.Join(dir, ".client-"+p.KeyID)
	if e = writeNew(tmp, raw); e != nil {
		return e
	}
	if e = os.Rename(tmp, filepath.Join(dir, "client.json")); e != nil {
		return e
	}
	if e = disk.SyncDir(dir); e != nil {
		return e
	}
	if e = os.Remove(filepath.Join(dir, old)); e != nil && !os.IsNotExist(e) {
		return e
	}
	log.Printf("certificate rotated; redistribute client.json and reopen clients")
	return disk.SyncDir(dir)
}

func monitorResources(ctx context.Context, s *server.Server) {
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	var last server.Alerts
	var lastAlert time.Time
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			if err := s.ReapIdle(now); err != nil {
				logger.Error("database_close_failed", "error", err)
			}
			cur := s.Alerts()
			if cur != last && now.Sub(lastAlert) >= 30*time.Second {
				lastAlert = now
				logger.Warn("service_limits_or_errors", "totals", cur)
				last = cur
			}
		}
	}
}
