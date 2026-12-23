package agent

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/ca"
)

func TestFilesAllowListAndHistory(t *testing.T) {
	root := t.TempDir()
	f := &Files{Root: root, Allowed: "/app/", History: "/app/pgforge-agent/data/config-history", Keep: 2}
	if _, err := f.Apply([]FileSpec{{Path: "/etc/passwd", Mode: 0o644, Content: []byte("x")}}); err == nil {
		t.Fatal("path outside /app accepted")
	}
	if _, err := f.Apply([]FileSpec{{Path: "/app/../etc/x", Mode: 0o644}}); err == nil {
		t.Fatal("traversal accepted")
	}
	p := "/app/postgres/config/patroni.yml"
	for i, c := range []string{"v1", "v2", "v3", "v4", "v4"} {
		res, err := f.Apply([]FileSpec{{Path: p, Mode: 0o600, Content: []byte(c)}})
		if err != nil {
			t.Fatal(err)
		}
		if want := i != 4; res[0].Changed != want {
			t.Fatalf("step %d changed=%v", i, res[0].Changed)
		}
	}
	st, _ := os.Stat(filepath.Join(root, p))
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", st.Mode())
	}
	hist, _ := os.ReadDir(filepath.Join(root, "app/pgforge-agent/data/config-history/app/postgres/config/patroni.yml"))
	if len(hist) != 2 {
		t.Fatalf("history kept %d, want 2", len(hist))
	}
	h, _ := f.Hashes([]string{p, "/app/missing"})
	if h[p] == "" || h["/app/missing"] != "" {
		t.Fatalf("hashes %v", h)
	}
}

func TestOSRelease(t *testing.T) {
	root = t.TempDir()
	defer func() { root = "/" }()
	os.MkdirAll(filepath.Join(root, "etc"), 0o755)
	os.WriteFile(filepath.Join(root, "etc/os-release"), []byte("ID=\"rhel\"\nVERSION_ID=\"9.4\"\nPRETTY_NAME=\"Red Hat Enterprise Linux 9.4\"\n"), 0o644)
	f := Gather("test")
	if f.OSID != "rhel" || f.OSVersion != "9.4" {
		t.Fatalf("facts %+v", f)
	}
}

// In its container the agent sees the host's /proc under -host-root, but /app
// at its own path: the checks for free space read zero before.
func TestAppPathOutsideHostRoot(t *testing.T) {
	root = t.TempDir()
	defer func() { root = "/" }()
	if p := appPath("/tmp"); p != "/tmp" {
		t.Fatalf("got %s", p)
	}
	_ = os.Mkdir(filepath.Join(root, "tmp"), 0o755)
	if p := appPath("/tmp"); p != filepath.Join(root, "tmp") {
		t.Fatalf("got %s", p)
	}
}

func TestMTLSOnlyController(t *testing.T) {
	root, _ := ca.New("test")
	srvLeaf, _ := root.Issue(ca.Request{CommonName: "pg-node1", IPs: []string{"127.0.0.1"}, Usage: ca.Server})
	ctlLeaf, _ := root.Issue(ca.Request{CommonName: ControllerCN, Usage: ca.Client})
	otherLeaf, _ := root.Issue(ca.Request{CommonName: "pg-node2", Usage: ca.Client})
	srvCert, _ := tls.X509KeyPair(srvLeaf.CertPEM, srvLeaf.KeyPEM)
	ctlCert, _ := tls.X509KeyPair(ctlLeaf.CertPEM, ctlLeaf.KeyPEM)
	otherCert, _ := tls.X509KeyPair(otherLeaf.CertPEM, otherLeaf.KeyPEM)

	dir := t.TempDir()
	s := &Server{Version: "test", Files: &Files{Root: dir, Allowed: "/app/"}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewUnstartedServer(s.Handler())
	ts.TLS = TLSConfig(srvCert, root.Pool())
	ts.StartTLS()
	defer ts.Close()

	ctx := context.Background()
	c := NewClient(ts.URL, ctlCert, root.Pool())
	res, err := c.Apply(ctx, ApplyRequest{
		Files:   []FileSpec{{Path: "/app/haproxy/config/haproxy.cfg", Mode: 0o640, Content: []byte("stats auth admin:{{ secret:haproxy_stats }}")}},
		Secrets: map[string]string{"haproxy_stats": "s3cret"},
	})
	if err != nil || len(res) != 1 || !res[0].Changed {
		t.Fatalf("apply: %+v %v", res, err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "app/haproxy/config/haproxy.cfg"))
	if !strings.Contains(string(b), "admin:s3cret") {
		t.Fatalf("secret not substituted: %s", b)
	}
	if _, err := c.Apply(ctx, ApplyRequest{Files: []FileSpec{{Path: "/app/x", Mode: 0o600, Content: []byte("{{ secret:nope }}")}}}); err == nil {
		t.Fatal("missing secret accepted")
	}
	if _, err := NewClient(ts.URL, otherCert, root.Pool()).Facts(ctx); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("non-controller client accepted: %v", err)
	}
}

// The controller asks for the hash of a directory to learn that it is there:
// agents of every version answer with this text (controller/strangers.go).
func TestHashOfADirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "app/etcd/data/member"), 0o700); err != nil {
		t.Fatal(err)
	}
	f := &Files{Root: root, Allowed: "/app/"}
	if _, err := f.Hashes([]string{"/app/etcd/data/member"}); err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Fatal(err)
	}
	if h, err := f.Hashes([]string{"/app/etcd/data/other"}); err != nil || h["/app/etcd/data/other"] != "" {
		t.Fatal(h, err)
	}
}
