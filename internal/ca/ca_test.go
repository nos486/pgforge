package ca

import (
	"crypto/tls"
	"crypto/x509"
	"io"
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
