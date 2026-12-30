// Package localapi defines the local HTTPS bootstrap profile. No engine dependency.
package localapi

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"

	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

const AdminAddress = "127.0.0.1:8444"
const Address = "127.0.0.1:8443"
const MaxBody = 1 << 20
const MaxPoints = 4096
const MaxTags = 256

type Profile struct {
	DB, Table, Kind string
	Token           string `json:"-"`
	Certificate     string
}

func Create(dir, db, table, kind string) error {
	if db == "" || table == "" || (kind != "float" && kind != "int") {
		return errors.New("require db, table and kind float or int")
	}
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return err
	}
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "QV local"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.AddDate(1, 0, 0),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, private)
	if err != nil {
		return err
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return err
	}
	p := Profile{
		DB: db, Table: table, Kind: kind,

		Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
	}
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	if err = os.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("*\n"), 0600); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "server.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "client.json"), data, 0600)
}

func Load(path string) (Profile, error) {
	var p Profile
	data, err := os.ReadFile(path)
	if err != nil {
		return p, err
	}
	if err = json.Unmarshal(data, &p); err != nil {
		return p, err
	}
	if p.DB == "" || p.Table == "" || p.Certificate == "" || (p.Kind != "float" && p.Kind != "int") {
		return Profile{}, errors.New("invalid local profile")
	}
	return p, nil
}
