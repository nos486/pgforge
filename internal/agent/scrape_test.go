package agent

import (
	"crypto/tls"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/spec"
)

func TestScrapeCertificateReadsMetricsOnly(t *testing.T) {
	if ScrapeCN != pki.CNScrape || ControllerCN != pki.CNController {
		t.Fatal("the agent and the CA use different names")
	}
	root, _ := ca.New("test")
	pair := func(l *ca.Leaf, err error) tls.Certificate {
		if err != nil {
			t.Fatal(err)
		}
		c, err := tls.X509KeyPair(l.CertPEM, l.KeyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	scrape := pair(pki.ScrapeLeaf(root))
	ctl := pair(pki.Controller(root))
	srv := pair(root.Issue(ca.Request{CommonName: "pg-node1", IPs: []string{"127.0.0.1"}, Usage: ca.Server}))

	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	epoch := &EpochGuard{Path: filepath.Join(dir, "epoch")}
	x := OSExec{}
	s := &Server{Version: "test", Files: &Files{Root: dir, Allowed: "/app/"}, Backup: &Backup{X: x, Root: dir, Log: log}, Ops: &Ops{X: x}, Epoch: epoch, Log: log}
	caFile := filepath.Join(dir, ScrapeCAFile)
	ts := httptest.NewUnstartedServer(s.Handler())
	ts.TLS = TLSConfig(srv, root.Pool())
	ts.TLS.GetConfigForClient = (&ScrapeTrust{Base: ts.TLS, CA: root.PEM, File: caFile, Log: log}).ConfigForClient
	ts.StartTLS()
	defer ts.Close()

	call := func(cert tls.Certificate, method, path string, hdr ...string) (int, string, error) {
		hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: root.Pool()}}}
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader("{}"))
		for i := 0; i+1 < len(hdr); i += 2 {
			req.Header.Set(hdr[i], hdr[i+1])
		}
		resp, err := hc.Do(req)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), nil
	}

	// Before the CA file is there nothing changes.
	if _, _, err := call(scrape, "GET", "/metrics"); err == nil {
		t.Fatal("accepted without its CA")
	}
	if code, _, err := call(ctl, "GET", "/v1/controller/epoch"); code != 200 {
		t.Fatal(code, err)
	}
	c := &spec.Cluster{}
	files, err := pki.ScrapeTrust(root, c, spec.Server{})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if filepath.Base(f.Path) == ScrapeCAFile {
			if err := os.WriteFile(caFile, f.Content, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, p := range []string{"/metrics", "/metrics?backup_instance=second", "/metrics?backup_instance=-"} {
		if code, body, err := call(scrape, "GET", p, EpochHeader, "999"); code != 200 || !strings.Contains(body, "pgfort_") {
			t.Fatalf("%s: %d %v", p, code, err)
		}
	}
	if e, _ := epoch.Current(); e != 0 {
		t.Fatalf("a scrape raised the controller epoch to %d: the controller is locked out", e)
	}
	for _, r := range [][2]string{{"POST", "/metrics"}, {"HEAD", "/metrics"}, {"GET", "/v1/facts"}, {"GET", "/v1/certs"}, {"GET", "/v1/pg/objects"}, {"POST", "/v1/files/apply"},
		{"POST", "/v1/compose/up"}, {"GET", "/metrics/../v1/facts"}, {"GET", "//metrics"}, {"GET", "/v1/controller/epoch"}} {
		for _, inst := range []string{"", "second"} {
			if code, _, err := call(scrape, r[0], r[1], instanceHeader, inst); code != http.StatusForbidden {
				t.Errorf("%s %s answers %d %v", r[0], r[1], code, err)
			}
		}
	}
	if code, _, err := call(ctl, "GET", "/v1/controller/epoch"); code != 200 {
		t.Fatal(code, err)
	}
	// A certificate with that name from the internal CA is no more than that.
	named := pair(root.Issue(ca.Request{CommonName: ScrapeCN, Usage: ca.Client}))
	if code, _, _ := call(named, "GET", "/v1/controller/epoch"); code != http.StatusForbidden {
		t.Fatal(code)
	}
	// A broken file costs the scrapes, not the controller.
	_ = os.WriteFile(caFile, []byte("x"), 0o644)
	if code, _, err := call(ctl, "GET", "/v1/controller/epoch"); code != 200 {
		t.Fatal(code, err)
	}
	if !Gather("x").ScrapeCert {
		t.Fatal("the controller cannot see that this agent is ready")
	}
}
