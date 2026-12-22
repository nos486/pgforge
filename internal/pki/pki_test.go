package pki

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func setup(t *testing.T) (*ca.CA, *spec.Cluster) {
	root, err := ca.New("test")
	if err != nil {
		t.Fatal(err)
	}
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return root, c
}

func get(fs []render.File, p string) *render.File {
	for i := range fs {
		if fs[i].Path == p {
			return &fs[i]
		}
	}
	return nil
}

func cert(t *testing.T, b []byte) *x509.Certificate {
	blk, _ := pem.Decode(b)
	c, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestDBNodeCerts(t *testing.T) {
	root, c := setup(t)
	s, _ := c.Server("pg-node1")
	files, err := Server(root, c, s)
	if err != nil {
		t.Fatal(err)
	}
	// Every path the rendered configs reference must exist.
	rendered, _ := render.Server(c, s)
	var all strings.Builder
	for _, f := range rendered {
		all.Write(f.Content)
	}
	for _, p := range []string{
		"/app/postgres/config/certs/server.crt", "/app/postgres/config/certs/patroni-api.key",
		"/app/postgres/config/certs/etcd-client.crt", "/app/pgbouncer/config/certs/server.key",
		"/app/pgbackrest/config/certs/client.crt", "/app/etcd/config/certs/peer.crt",
		"/app/pgforge-agent/config/certs/agent.crt",
	} {
		f := get(files, p)
		if f == nil {
			t.Fatalf("missing %s", p)
		}
		if strings.HasSuffix(p, ".key") && f.Mode != 0o600 {
			t.Errorf("%s mode %o", p, f.Mode)
		}
	}
	srv := cert(t, get(files, "/app/postgres/config/certs/server.crt").Content)
	if _, err := srv.Verify(x509.VerifyOptions{Roots: root.Pool(), DNSName: "pg-node1"}); err != nil {
		t.Fatal(err)
	}
	if err := srv.VerifyHostname("10.10.0.11"); err != nil {
		t.Fatal(err)
	}
	if get(files, "/app/postgres/config/certs/server.crt").UID != 999 || get(files, "/app/etcd/config/certs/server.key").UID != 1001 {
		t.Error("wrong owners")
	}
	// etcd's JSON gateway is a client of its own listener.
	if _, err := cert(t, get(files, "/app/etcd/config/certs/server.crt").Content).Verify(x509.VerifyOptions{
		Roots: root.Pool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Errorf("etcd server certificate as a client: %v", err)
	}
	if cert(t, get(files, "/app/pgbackrest/config/certs/client.crt").Content).Subject.CommonName != CNPgBackRestClient {
		t.Error("pgbackrest client CN")
	}
}

func TestLBPemLoads(t *testing.T) {
	root, c := setup(t)
	s, _ := c.Server("lb-a")
	files, err := Server(root, c, s)
	if err != nil {
		t.Fatal(err)
	}
	p := get(files, "/app/haproxy/config/certs/haproxy-client.pem").Content
	if _, err := tls.X509KeyPair(p, p); err != nil {
		t.Fatalf("haproxy pem: %v", err)
	}
	if get(files, "/app/postgres/config/certs/server.crt") != nil {
		t.Error("lb must not get postgres certs")
	}
}

func TestControllerAndRegistry(t *testing.T) {
	root, c := setup(t)
	s, _ := c.Server("controller")
	files, err := Server(root, c, s)
	if err != nil {
		t.Fatal(err)
	}
	reg := cert(t, get(files, "/app/registry/config/certs/registry.crt").Content)
	if err := reg.VerifyHostname("registry.pgforge.local"); err != nil {
		t.Fatal(err)
	}
	l, err := Controller(root)
	if err != nil || l.Cert.Subject.CommonName != CNController {
		t.Fatal(err)
	}
}
