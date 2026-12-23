package ca

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestIssueAndVerify(t *testing.T) {
	root, err := New("PGForge Test CA")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := root.Save(dir); err != nil {
		t.Fatal(err)
	}
	root, err = Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := root.Issue(Request{CommonName: "pg-node1", IPs: []string{"127.0.0.1"}, Usage: Server})
	if err != nil {
		t.Fatal(err)
	}
	_, err = leaf.Cert.Verify(x509.VerifyOptions{Roots: root.Pool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.Cert.Verify(x509.VerifyOptions{Roots: root.Pool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err == nil {
		t.Fatal("server-only cert must not verify as client")
	}
	soon, _, err := ExpiresWithin(leaf.CertPEM, 30*24*time.Hour)
	if err != nil || soon {
		t.Fatalf("fresh cert reported expiring: %v %v", soon, err)
	}
}

func TestMutualTLS(t *testing.T) {
	root, _ := New("ca")
	srv, _ := root.Issue(Request{CommonName: "server", IPs: []string{"127.0.0.1"}, Usage: Server})
	cli, _ := root.Issue(Request{CommonName: "client", Usage: Client})
	sc, _ := tls.X509KeyPair(srv.CertPEM, srv.KeyPEM)
	cc, _ := tls.X509KeyPair(cli.CertPEM, cli.KeyPEM)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{sc}, ClientCAs: root.Pool(), ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			_, _ = c.Write([]byte("ok"))
			c.Close()
		}
	}()
	conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{RootCAs: root.Pool(), Certificates: []tls.Certificate{cc}, ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(conn)
	if string(b) != "ok" {
		t.Fatalf("got %q", b)
	}
}

// Every server trusts one CA: a file of it that cannot be read must not lead to
// a new one in its place.
func TestLoadOrCreateNeverReplaces(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ca")
	first, created, err := LoadOrCreate(dir, "x")
	if err != nil || !created {
		t.Fatal(created, err)
	}
	if again, created, err := LoadOrCreate(dir, "x"); err != nil || created || !again.Cert.Equal(first.Cert) {
		t.Fatal(created, err)
	}
	for _, f := range []string{"ca.crt", "ca.key"} {
		p := filepath.Join(dir, f)
		old, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		other := map[string]string{"ca.crt": "ca.key", "ca.key": "ca.crt"}[f]
		keep, _ := os.ReadFile(filepath.Join(dir, other))
		for _, broken := range []func() error{
			func() error { return os.WriteFile(p, nil, 0o600) },
			func() error { return os.Remove(p) },
		} {
			if err := broken(); err != nil {
				t.Fatal(err)
			}
			if _, _, err := LoadOrCreate(dir, "x"); err == nil {
				t.Fatalf("a new CA beside a broken %s", f)
			}
			if b, _ := os.ReadFile(filepath.Join(dir, other)); !bytes.Equal(b, keep) {
				t.Fatalf("%s was overwritten", other)
			}
		}
		if err := os.WriteFile(p, old, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// A first start that is cut leaves nothing that stops the next one.
func TestCAAppearsWhole(t *testing.T) {
	for what, prepare := range map[string]func(dir string) error{
		"nothing there":      func(string) error { return nil },
		"an empty directory": func(dir string) error { return os.MkdirAll(dir, 0o700) },
		"other files": func(dir string) error {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(dir, "hostkeys.json"), []byte("{}"), 0o600)
		},
		"a start that was cut": func(dir string) error {
			if err := os.MkdirAll(dir+".new", 0o700); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(dir+".new", "ca.crt"), []byte("half"), 0o644)
		},
	} {
		dir := filepath.Join(t.TempDir(), "data", "ca")
		if err := prepare(dir); err != nil {
			t.Fatal(err)
		}
		first, created, err := LoadOrCreate(dir, "x")
		if err != nil || !created {
			t.Fatalf("%s: %v %v", what, created, err)
		}
		if again, created, err := LoadOrCreate(dir, "x"); err != nil || created || !again.Cert.Equal(first.Cert) {
			t.Fatalf("%s: %v %v", what, created, err)
		}
		if _, err := os.Stat(dir + ".new"); !os.IsNotExist(err) {
			t.Fatalf("%s: %v", what, err)
		}
		if fi, err := os.Stat(filepath.Join(dir, "ca.key")); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v %v", what, fi, err)
		}
	}
}
