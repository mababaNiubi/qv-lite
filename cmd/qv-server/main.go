// qv-server starts a loopback-only data endpoint with a dedicated store.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/server"
)

func main() {
	dir := flag.String("dir", "", "private service directory (required)")
	init := flag.Bool("init", false, "create a new service directory, credentials and table, then exit")
	db := flag.String("db", "plant", "initial database")
	table := flag.String("table", "temperature", "initial table")
	kind := flag.String("kind", "float", "initial type: float or int")
	renew := flag.Bool("renew-setup", false, "offline: replace a pending setup code")
	recoverUser := flag.String("recover-admin", "", "offline: invalidate a local administrator password and issue an activation code")
	out := flag.String("out", "", "new private file for offline recovery code")
	backup := flag.String("backup", "", "offline: copy to a new backup directory")
	restore := flag.String("restore", "", "offline: restore backup into new -dir")
	verify := flag.Bool("verify", false, "verify backup in -dir")
	rotate := flag.Bool("rotate-cert", false, "offline: replace TLS key and certificate")
	port := flag.Int("port", 8443, "initial loopback data port")
	admin := flag.Int("admin-port", 8444, "initial loopback management port")
	flag.Parse()
	if !*init {
		flag.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "db", "table", "kind", "port", "admin-port":
				fmt.Fprintf(os.Stderr, "-%s requires -init\n", f.Name)
				os.Exit(2)
			}
		})
	}
	modes := 0
	for _, on := range []bool{*renew, *recoverUser != "", *init, *rotate, *backup != "", *restore != "", *verify} {
		if on {
			modes++
		}
	}
	if modes > 1 || (*renew || *recoverUser != "") != (*out != "") || *dir == "" || flag.NArg() != 0 || *port < 1 || *admin < 1 || *port > 65535 || *admin > 65535 || *port == *admin {
		flag.Usage()
		os.Exit(2)
	}
	ctx := context.Background()
	if modes == 0 {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}
	var err error
	switch {
	case *init:
		err = initialize(*dir, *db, *table, *kind, uint16(*port), uint16(*admin))
	case *verify:
		err = verifyBackup(*dir)
	case *restore != "":
		err = restoreBackup(*restore, *dir)
	default:
		err = run(ctx, *dir, *recoverUser, *out, *backup, *rotate)
	}
	if err != nil {
		log.Fatal(err)
	}
	if *restore != "" {
		fmt.Println("Restored with new TLS identity and invalidated credentials. Recover an enabled administrator with -recover-admin, or use -renew-setup for an unbootstrapped instance.")
	}
	if *init {
		fmt.Println("Use qvctl bootstrap with", filepath.Join(*dir, "setup.code"))
	}
}
func run(ctx context.Context, dir string, recoverUser, out, backup string, rotate bool) (err error) {
	abs, e := filepath.Abs(dir)
	if e != nil {
		return e
	}
	if real, e := filepath.EvalSymlinks(abs); e == nil {
		abs = real
	}
	if strings.EqualFold(filepath.Base(abs), "instance") {
		if _, e := os.Stat(filepath.Join(filepath.Dir(abs), manifest)); !os.IsNotExist(e) {
			return errors.New("restore a backup into a new directory before use")
		}
	}
	profile, err := localapi.Load(filepath.Join(dir, "client.json"))
	if err != nil {
		return err
	}
	cfg, err := readConfig(dir)
	if err != nil {
		return err
	}
	store, err := openExisting(dir, cfg)
	if err != nil {
		return err
	}
	var watchdog *time.Timer
	defer func() {
		if watchdog != nil {
			watchdog.Stop()
		}
	}()
	defer func() { err = errors.Join(err, store.Close()) }()
	// Never start catalog reconciliation or lazy-open a database while copying.
	if backup != "" {
		if _, _, e := loadPair(dir, profile); e != nil {
			return e
		}
		return backupStore(dir, backup)
	}
	svc, err := server.Open(store, dir, profile.DB, false)
	if err != nil {
		return err
	}
	if out != "" {
		return svc.OfflineRecovery(recoverUser, out)
	}
	if rotate {
		return rotateCertificate(dir, profile)
	}

	cert, leaf, err := loadPair(dir, profile)
	if err != nil {
		return err
	}
	if now := time.Now(); now.After(leaf.NotAfter) || now.Before(leaf.NotBefore) {
		return errors.New("local TLS certificate outside validity period; check clock or use -rotate-cert")
	}
	monitorCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err = svc.Configure(cfg.Limits); err != nil {
		return err
	}
	startMonitor(monitorCtx, svc, dir, cfg, leaf.NotAfter)
	stopped := make(chan struct{})
	go func() { defer close(stopped); monitorResources(monitorCtx, svc) }()
	defer func() { cancel(); <-stopped }()
	done := make(chan error, 2)
	var running []*http.Server
	start := func(addr string, admin bool) error {
		ln, e := net.Listen("tcp4", addr)
		if e != nil {
			return e
		}
		maxSockets := 128
		if admin {
			maxSockets = 16
		}
		ln = &boundedListener{Listener: ln, slots: make(chan struct{}, maxSockets), change: func(delta int64) { svc.Socket(admin, delta) }, refused: svc.SocketRefused}
		srv := &http.Server{
			HTTP2:   &http.HTTP2Config{MaxConcurrentStreams: 32},
			Handler: svc.Handler(admin), ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second,
			IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
			TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}},
		}
		running = append(running, srv)
		go func() { done <- srv.ServeTLS(ln, "", "") }()
		log.Printf("listening on https://%s", addr)
		return nil
	}
	if err = start(profile.Address(true), true); err != nil {
		return err
	}
	defer func() {
		svc.Drain()
		// Bound the entire exit path including any uninterruptible store.Close.
		timeout := time.Duration(cfg.ShutdownSeconds) * time.Second
		watchdog = time.AfterFunc(timeout+time.Second, func() {
			log.Print("shutdown deadline exceeded; unacknowledged writes unknown; recovery required")
			os.Exit(1)
		})
		err = errors.Join(err, shutdown(running, timeout))
	}()
	select {
	case <-svc.Ready():
	case err = <-done:
		return err
	case <-ctx.Done():
		return nil
	}
	if err = start(profile.Address(false), false); err != nil {
		return err
	}
	svc.Serving(leaf.NotAfter)
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		return nil
	}
}

func shutdown(running []*http.Server, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var wg sync.WaitGroup
	results := make(chan error, len(running))
	for _, srv := range running {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := srv.Shutdown(ctx)
			if e != nil {
				e = errors.Join(e, srv.Close())
			}
			results <- e
		}()
	}
	wg.Wait()
	close(results)
	var err error
	for e := range results {
		err = errors.Join(err, e)
	}
	return err
}
