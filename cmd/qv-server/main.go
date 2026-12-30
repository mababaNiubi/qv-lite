// qv-server starts a loopback-only data endpoint with a dedicated store.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/server"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func main() {
	dir := flag.String("dir", "", "private service directory (required)")
	upgrade := flag.Bool("upgrade", false, "add account security to an existing local service and retire static tokens")
	init := flag.Bool("init", false, "create a new service directory, credentials and table, then exit")
	db := flag.String("db", "plant", "initial database")
	table := flag.String("table", "temperature", "initial table")
	kind := flag.String("kind", "float", "initial type: float or int")
	renew := flag.Bool("renew-setup", false, "offline: replace a pending setup code")
	recoverUser := flag.String("recover-admin", "", "offline: invalidate a local administrator password and issue an activation code")
	out := flag.String("out", "", "new private file for offline recovery code")
	flag.Parse()
	recovery := *renew || *recoverUser != ""
	if recovery != (*out != "") || recovery && (*init || *upgrade) || *renew && *recoverUser != "" || *init && *upgrade || *dir == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *init {
		if err := localapi.Create(*dir, *db, *table, *kind); err != nil {
			log.Fatal(err)
		}
	}
	if err := run(ctx, *dir, *init, *upgrade, *recoverUser, *out); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, dir string, init, upgrade bool, recoverUser, out string) (err error) {
	profile, err := localapi.Load(filepath.Join(dir, "client.json"))
	if err != nil {
		return err
	}
	private, err := os.ReadFile(filepath.Join(dir, "server.key"))
	if err != nil {
		return err
	}
	cert, err := tls.X509KeyPair([]byte(profile.Certificate), private)
	if err != nil {
		return err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return err
	}
	if time.Now().After(leaf.NotAfter) {
		return errors.New("local TLS certificate expired")
	}
	path := filepath.Join(dir, "data")
	if !init {
		if _, err = os.Stat(filepath.Join(path, "CATALOG")); err != nil {
			return err
		}
	}
	store, err := tsdb.OpenStore(path, tsdb.Options{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	if init {
		db, e := store.CreateDatabase(profile.DB)
		if e != nil {
			return e
		}
		if e = db.CreateTable(profile.Table, tsdb.TableKind(profile.Kind)); e != nil {
			return e
		}
	}
	svc, err := server.Open(store, dir, profile.DB, init || upgrade)
	if err != nil {
		return err
	}
	if init || upgrade {
		fmt.Println("Use qvctl bootstrap with", filepath.Join(dir, "setup.code"))
		return nil
	}
	if out != "" {
		return svc.OfflineRecovery(recoverUser, out)
	}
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
		ln = &boundedListener{Listener: ln, slots: make(chan struct{}, maxSockets)}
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
	if err = start(localapi.AdminAddress, true); err != nil {
		return err
	}
	defer func() {
		for _, srv := range running {
			err = errors.Join(err, srv.Shutdown(context.Background()))
		}
	}()
	select {
	case <-svc.Ready():
	case err = <-done:
		return err
	case <-ctx.Done():
		return nil
	}
	if err = start(localapi.Address, false); err != nil {
		return err
	}
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		return nil
	}
}
