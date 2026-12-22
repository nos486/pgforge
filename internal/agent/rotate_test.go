package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ca"
)

func TestServicePasswordSQL(t *testing.T) {
	v := "SCRAM-SHA-256$4096:c2FsdA==$c3RvcmVk:c2VydmVy"
	q, err := ServicePasswordSQL(ServicePasswordRequest{Role: "replicator", Verifier: v})
	if err != nil || !strings.Contains(q, `ALTER ROLE "replicator" WITH PASSWORD '`+v+`'`) || !strings.Contains(q, "pg_is_in_recovery") {
		t.Fatalf("%q %v", q, err)
	}
	for _, bad := range []ServicePasswordRequest{
		{Role: "app_user", Verifier: v},
		{Role: "postgres", Verifier: "plain-text"},
		{Role: "postgres", Verifier: v + "'; DROP ROLE x; --"},
	} {
		if _, err := ServicePasswordSQL(bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestLoginCheckKeepsThePasswordOffTheCommandLine(t *testing.T) {
	x := &fakeExec{}
	o := &Ops{X: x}
	err := o.LoginCheck(context.Background(), LoginCheckRequest{Host: "10.0.0.11", Port: 5432, User: "replicator", Replication: true, Password: "pa ss'word"})
	if err != nil {
		t.Fatal(err)
	}
	c := x.calls[0]
	if strings.Contains(c.cmd, "pa ss'word") || c.input != "pa ss'word\n" {
		t.Fatalf("%+v", c)
	}
	if !strings.HasSuffix(c.cmd, "sh 10.0.0.11 5432 replicator postgres 1") {
		t.Fatalf("%s", c.cmd)
	}
	for _, bad := range []LoginCheckRequest{
		{Host: "db; rm -rf /", Port: 5432, User: "replicator", Password: "x"},
		{Host: "10.0.0.1", Port: 0, User: "replicator", Password: "x"},
		{Host: "10.0.0.1", Port: 5432, User: "app", Password: "x"},
		{Host: "10.0.0.1", Port: 5432, User: "postgres", Database: "a b", Password: "x"},
		{Host: "10.0.0.1", Port: 5432, User: "postgres", Password: "two\nlines"},
	} {
		if _, err := LoginCheckArgs(bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestListCertsAndReloader(t *testing.T) {
	root := t.TempDir()
	c, err := ca.New("test CA")
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := c.Issue(ca.Request{CommonName: "pg-node1", IPs: []string{"10.0.0.11"}, Usage: ca.Server, Validity: 48 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "app/postgres/config/certs")
	os.MkdirAll(dir, 0o755)
	os.WriteFile(filepath.Join(dir, "ca.crt"), c.PEM, 0o644)
	os.WriteFile(filepath.Join(dir, "server.crt"), leaf.CertPEM, 0o644)
	os.WriteFile(filepath.Join(dir, "server.key"), leaf.KeyPEM, 0o600)
	hdir := filepath.Join(root, "app/haproxy/config/certs")
	os.MkdirAll(hdir, 0o755)
	os.WriteFile(filepath.Join(hdir, "haproxy-server.pem"), append(append([]byte{}, leaf.CertPEM...), leaf.KeyPEM...), 0o600)

	list, err := ListCerts(root)
	if err != nil || len(list) != 3 {
		t.Fatalf("%+v %v", list, err)
	}
	var server CertInfo
	for _, ci := range list {
		if ci.Path == "/app/postgres/config/certs/server.crt" {
			server = ci
		}
	}
	if server.Subject != "pg-node1" || server.IsCA || len(server.IPs) != 1 || time.Until(server.NotAfter) > 49*time.Hour {
		t.Fatalf("%+v", server)
	}
	if s, _ := ca.Serial(leaf.CertPEM); s != server.Serial {
		t.Fatalf("serial %s vs %s", s, server.Serial)
	}

	rl := &CertReloader{CertFile: filepath.Join(dir, "server.crt"), KeyFile: filepath.Join(dir, "server.key")}
	first, err := rl.Load()
	if err != nil {
		t.Fatal(err)
	}
	next, _ := c.Issue(ca.Request{CommonName: "pg-node1", Usage: ca.Server})
	// Half-written pair: the old certificate stays in use.
	time.Sleep(10 * time.Millisecond)
	os.WriteFile(rl.CertFile, next.CertPEM, 0o644)
	if got, err := rl.Load(); err != nil || got != first {
		t.Fatalf("mismatched pair replaced the certificate: %v", err)
	}
	os.WriteFile(rl.KeyFile, next.KeyPEM, 0o600)
	got, err := rl.Load()
	if err != nil || got == first || got.Leaf == nil && len(got.Certificate) == 0 {
		t.Fatalf("new pair not loaded: %v", err)
	}
}
