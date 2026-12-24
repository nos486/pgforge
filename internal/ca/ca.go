// Package ca is PgFort's internal certificate authority (plan §1, §14). It
// issues the server and client certificates for mTLS between etcd, Patroni,
// PostgreSQL, pgBackRest, HAProxy, the agent and the controller.
package ca

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Usage selects the extended key usage of an issued certificate.
type Usage int

const (
	Server Usage = 1 << iota
	Client
	ServerClient = Server | Client
)

// CA holds the root certificate and key.
type CA struct {
	Cert *x509.Certificate
	Key  crypto.Signer
	PEM  []byte
}

// Default validity periods.
const (
	RootValidity = 10 * 365 * 24 * time.Hour
	LeafValidity = 2 * 365 * 24 * time.Hour
)

// LabLeafValidityEnv, when set to a Go duration such as "2h", shortens the
// default leaf validity. It exists to test certificate renewal and expiry
// in a lab; never set it in production.
const LabLeafValidityEnv = "PGFORT_LEAF_VALIDITY"

// DefaultLeafValidity is LeafValidity, or the lab override.
func DefaultLeafValidity() time.Duration {
	if v := os.Getenv(LabLeafValidityEnv); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return LeafValidity
}

// New creates a new self-signed root CA.
func New(commonName string) (*CA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := randSerial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName, Organization: []string{"PgFort"}},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(RootValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &CA{Cert: cert, Key: key, PEM: pemBlock("CERTIFICATE", der)}, nil
}

// Derive returns a second root CA whose key follows from this one's. It is the
// same at every call, byte for byte, so it needs no file and no backup. A
// certificate it signs is worth nothing where only this CA is trusted.
func (c *CA) Derive(commonName string) (*CA, error) {
	k, ok := c.Key.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("ca: unsupported key type")
	}
	secret, err := k.Bytes()
	if err != nil {
		return nil, err
	}
	var key *ecdsa.PrivateKey
	for i := 0; key == nil; i++ { // a value outside the curve's order is as good as impossible
		b, err := hkdf.Key(sha256.New, secret, nil, fmt.Sprintf("pgfort derived ca/%s/%d", commonName, i), 32)
		if err != nil {
			return nil, err
		}
		if key, err = ecdsa.ParseRawPrivateKey(elliptic.P256(), b); err != nil && i > 8 {
			return nil, err
		}
	}
	pub, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		return nil, err
	}
	id := sha256.Sum256(pub)
	tmpl := &x509.Certificate{
		SerialNumber:          new(big.Int).SetBytes(id[:16]),
		Subject:               pkix.Name{CommonName: commonName, Organization: []string{"PgFort"}},
		NotBefore:             c.Cert.NotBefore,
		NotAfter:              c.Cert.NotAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	// Without a random source ECDSA signs deterministically (RFC 6979).
	der, err := x509.CreateCertificate(nil, tmpl, tmpl, key.Public(), key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &CA{Cert: cert, Key: key, PEM: pemBlock("CERTIFICATE", der)}, nil
}

// Load reads ca.crt and ca.key from dir.
func Load(dir string) (*CA, error) {
	crtPEM, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	keyPEM, err := os.ReadFile(filepath.Join(dir, "ca.key"))
	if err != nil {
		return nil, err
	}
	cb, _ := pem.Decode(crtPEM)
	kb, _ := pem.Decode(keyPEM)
	if cb == nil || kb == nil {
		return nil, errors.New("ca: invalid PEM")
	}
	cert, err := x509.ParseCertificate(cb.Bytes)
	if err != nil {
		return nil, err
	}
	key, err := x509.ParseECPrivateKey(kb.Bytes)
	if err != nil {
		return nil, err
	}
	return &CA{Cert: cert, Key: key, PEM: crtPEM}, nil
}

// LoadOrCreate loads the CA in dir and creates one only where there is none. One
// that cannot be read is never replaced: every server trusts it alone.
func LoadOrCreate(dir, commonName string) (c *CA, created bool, err error) {
	c, err = Load(dir)
	if err == nil {
		return c, false, nil
	}
	for _, f := range []string{"ca.crt", "ca.key"} {
		if _, serr := os.Lstat(filepath.Join(dir, f)); !errors.Is(serr, os.ErrNotExist) {
			return nil, false, fmt.Errorf("the CA in %s cannot be read: %w. A new one is not created, because the servers trust only this one: take the directory from a backup of the controller. Only if this controller never finished its first start, move the directory away and start again", dir, err)
		}
	}
	if c, err = New(commonName); err != nil {
		return nil, false, err
	}
	return c, true, c.saveNew(dir)
}

// saveNew makes dir appear with both files in it: a first start that is cut
// between them would leave a CA that cannot be read and is not replaced.
func (c *CA) saveNew(dir string) error {
	tmp := filepath.Clean(dir) + ".new"
	if err := os.RemoveAll(tmp); err != nil { // of a start that was cut
		return err
	}
	if err := c.Save(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, dir); err == nil {
		return nil
	}
	// dir holds other files, or is a mount of its own.
	if err := os.RemoveAll(tmp); err != nil {
		return err
	}
	return c.Save(dir)
}

// Save writes ca.crt (0644) and ca.key (0600) into dir, each complete or not at
// all.
func (c *CA) Save(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	k, ok := c.Key.(*ecdsa.PrivateKey)
	if !ok {
		return errors.New("ca: unsupported key type")
	}
	der, err := x509.MarshalECPrivateKey(k)
	if err != nil {
		return err
	}
	if err := writeWhole(filepath.Join(dir, "ca.crt"), c.PEM, 0o644); err != nil {
		return err
	}
	return writeWhole(filepath.Join(dir, "ca.key"), pemBlock("EC PRIVATE KEY", der), 0o600)
}

func writeWhole(p string, b []byte, mode os.FileMode) error {
	tmp := p + ".new"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, p)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// Request describes a leaf certificate.
type Request struct {
	CommonName string
	DNSNames   []string
	IPs        []string
	Usage      Usage
	Validity   time.Duration
}

// Leaf is an issued certificate with its key, both PEM encoded.
type Leaf struct {
	CertPEM []byte
	KeyPEM  []byte
	Cert    *x509.Certificate
}

// Issue signs a new leaf certificate.
func (c *CA) Issue(r Request) (*Leaf, error) {
	if r.CommonName == "" {
		return nil, errors.New("ca: common name required")
	}
	if r.Usage == 0 {
		r.Usage = ServerClient
	}
	if r.Validity == 0 {
		r.Validity = DefaultLeafValidity()
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := randSerial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	notAfter := now.Add(r.Validity)
	if notAfter.After(c.Cert.NotAfter) {
		notAfter = c.Cert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: r.CommonName, Organization: []string{"PgFort"}},
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		DNSNames:     r.DNSNames,
	}
	if r.Usage&Server != 0 {
		tmpl.ExtKeyUsage = append(tmpl.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
	}
	if r.Usage&Client != 0 {
		tmpl.ExtKeyUsage = append(tmpl.ExtKeyUsage, x509.ExtKeyUsageClientAuth)
	}
	for _, s := range r.IPs {
		ip := net.ParseIP(s)
		if ip == nil {
			return nil, fmt.Errorf("ca: invalid IP %q", s)
		}
		tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.Cert, key.Public(), c.Key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return &Leaf{CertPEM: pemBlock("CERTIFICATE", der), KeyPEM: pemBlock("EC PRIVATE KEY", kder), Cert: cert}, nil
}

// Pool returns a cert pool containing the CA.
func (c *CA) Pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(c.Cert)
	return p
}

// ExpiresWithin reports whether a PEM certificate expires within d (plan §11.16).
func ExpiresWithin(certPEM []byte, d time.Duration) (bool, time.Time, error) {
	b, _ := pem.Decode(certPEM)
	if b == nil {
		return false, time.Time{}, errors.New("ca: invalid PEM")
	}
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		return false, time.Time{}, err
	}
	return time.Until(c.NotAfter) < d, c.NotAfter, nil
}

func randSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
}

func pemBlock(typ string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
}

// Serial returns the hex serial number of the first certificate in certPEM.
func Serial(certPEM []byte) (string, error) {
	b, _ := pem.Decode(certPEM)
	if b == nil {
		return "", errors.New("ca: invalid PEM")
	}
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		return "", err
	}
	return c.SerialNumber.Text(16), nil
}
