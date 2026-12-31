// Package localapi defines the local HTTPS bootstrap profile. No engine dependency.
package localapi

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const MaxBody = 1 << 20
const MaxPoints = 4096
const MaxTags = 256

type Profile struct {
	DB, Table, Kind string
	Port, AdminPort uint16
	KeyID           string
	Certificate     string
}

func Certificate(now time.Time) (string, []byte, error) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return "", nil, err
	}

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
		return "", nil, err
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return "", nil, err
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), nil
}
func (p Profile) Address(admin bool) string {
	port := p.Port
	if admin {
		port = p.AdminPort
	}
	return "127.0.0.1:" + strconv.Itoa(int(port))
}
func NewKeyID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}
func (p Profile) KeyName() string {
	return "server-" + p.KeyID + ".key"
}
func Create(dir, db, table, kind string, port, admin uint16) error {
	if port == 0 || admin == 0 || port == admin || db == "" || table == "" || (kind != "float" && kind != "int") {
		return errors.New("invalid initial table")
	}
	crt, key, err := Certificate(time.Now())
	if err != nil {
		return err
	}
	p := Profile{
		DB: db, Table: table, Kind: kind,

		KeyID: NewKeyID(), Certificate: crt, Port: port, AdminPort: admin,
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
	if err = createFile(filepath.Join(dir, p.KeyName()), key); err != nil {
		return err
	}
	return createFile(filepath.Join(dir, "client.json"), data)
}
func createFile(name string, b []byte) error {
	f, e := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return e
	}
	_, e = f.Write(b)
	return errors.Join(e, f.Sync(), f.Close())
}

func Load(path string) (Profile, error) {
	var p Profile
	data, err := os.ReadFile(path)
	if err != nil {
		return p, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&p); err != nil {
		return Profile{}, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return Profile{}, errors.New("unexpected trailing profile data")
	}
	if _, e := hex.DecodeString(p.KeyID); e != nil || len(p.KeyID) != 32 || p.Port == 0 || p.AdminPort == 0 || p.Port == p.AdminPort {
		return Profile{}, errors.New("invalid key id or ports")
	}
	if p.DB == "" || p.Table == "" || p.Certificate == "" || (p.Kind != "float" && p.Kind != "int") {
		return Profile{}, errors.New("invalid local profile")
	}
	return p, nil
}
