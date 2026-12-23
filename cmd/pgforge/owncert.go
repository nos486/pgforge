package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
)

// ownCert is a certificate that this process serves. It is renewed while the
// process runs, which can be for years, and read again when somebody replaces
// the files.
type ownCert struct {
	log  *slog.Logger
	name string
	// files returns the certificate and key to serve, new ones when it is time.
	files func() (cert, key string, err error)

	mu   sync.Mutex
	pair *agent.CertReloader
}

const ownCertEvery = 6 * time.Hour

func (c *ownCert) renew() error {
	cert, key, err := c.files()
	if err != nil {
		return err
	}
	p := &agent.CertReloader{CertFile: cert, KeyFile: key}
	if _, err := p.Load(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pair = p
	return nil
}

func (c *ownCert) keep(ctx context.Context) {
	t := time.NewTicker(ownCertEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.renew(); err != nil {
				c.log.Error("the certificate cannot be renewed; the present one stays", "certificate", c.name, "err", err)
			}
		}
	}
}

func (c *ownCert) tls() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: func(h *tls.ClientHelloInfo) (*tls.Certificate, error) {
		c.mu.Lock()
		p := c.pair
		c.mu.Unlock()
		return p.GetCertificate(h)
	}}
}

// issuedCert keeps dir/ca/NAME.crt and NAME.key issued from the internal CA
// (created on first start) and renews them 30 days before they expire, when a
// requested address is missing or when they are not of this CA.
func issuedCert(dir, name string, req ca.Request) (string, string, error) {
	caDir := filepath.Join(dir, "ca")
	root, _, err := ca.LoadOrCreate(caDir, "PGForge Internal CA")
	if err != nil {
		return "", "", err
	}
	cert, key := filepath.Join(caDir, name+".crt"), filepath.Join(caDir, name+".key")
	if pair, err := tls.LoadX509KeyPair(cert, key); err == nil {
		b, _ := os.ReadFile(cert)
		_, verr := pair.Leaf.Verify(x509.VerifyOptions{Roots: root.Pool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
		if soon, _, _ := ca.ExpiresWithin(b, 30*24*time.Hour); !soon && verr == nil && covers(b, req) {
			return cert, key, nil
		}
	}
	if req.Validity == 0 {
		req.Validity = ca.LeafValidity // not shortened by the lab setting
	}
	leaf, err := root.Issue(req)
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(cert, leaf.CertPEM, 0o644); err != nil {
		return "", "", err
	}
	return cert, key, os.WriteFile(key, leaf.KeyPEM, 0o600)
}
