package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"net/http/httptest"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/store"
)

type scrapeLab struct {
	mu      sync.Mutex
	log     []string
	subject string          // of VictoriaMetrics' certificate
	jobs    string          // the scrape jobs on the controller server
	old     map[string]bool // servers with an old agent
}

type scrapeNode struct {
	okNode
	name string
	l    *scrapeLab
}

func (n scrapeNode) note(s string) { n.l.log = append(n.l.log, n.name+" "+s) }

func (n scrapeNode) Facts(context.Context) (agent.Facts, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	return agent.Facts{ScrapeCert: !n.l.old[n.name]}, nil
}

func (n scrapeNode) Certs(context.Context) ([]agent.CertInfo, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	return []agent.CertInfo{{Path: pki.ScrapeCertPath, Subject: n.l.subject}}, nil
}

func (n scrapeNode) Hashes(_ context.Context, paths []string) (map[string]string, error) {
	out := map[string]string{}
	for _, p := range paths {
		out[p] = "x"
	}
	return out, nil
}

func (n scrapeNode) ReloadMonitoring(context.Context) error {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	n.note("reload")
	return nil
}

func (n scrapeNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	for _, f := range r.Files {
		n.note(f.Path)
		if f.Path == pki.ScrapeCertPath && !pki.IsOldScrape(f.Content) {
			n.l.subject = pki.CNScrape
		}
		if strings.Contains(f.Path, "/scrape.d/") {
			n.l.jobs = string(f.Content)
		}
	}
	return nil, nil
}

// VictoriaMetrics of an installation from an older version gets the limited
// certificate only after every server was read with it.
func TestScrapeKeyIsLimited(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	root, err := ca.New("test CA")
	if err != nil {
		t.Fatal(err)
	}
	l := &scrapeLab{subject: pki.CNController, old: map[string]bool{"pg-node2": true}}
	refuses := "10.10.0.13:9187"
	var read []string
	clock := time.Now()
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), CA: root,
		Clock: func() time.Time { return clock },
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = scrapeNode{name: sv.Name, l: l}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		},
		ScrapeRead: func(_ context.Context, url string) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			read = append(read, url)
			if refuses != "" && strings.Contains(url, refuses) {
				return errors.New("remote error: tls: unknown certificate authority")
			}
			if strings.Contains(url, "10.10.0.12:9127") {
				return syscall.ECONNREFUSED // an exporter that is down
			}
			return nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PgFort-Reason": "initial"})
	ctx := context.Background()
	look := func() string {
		t.Helper()
		if err := s.limitScrapeKeys(ctx); err != nil {
			t.Fatal(err)
		}
		s.jobs.wg.Wait()
		l.mu.Lock()
		defer l.mu.Unlock()
		return strings.Join(l.log, "\n")
	}

	// Never rolled out: not this loop's business.
	if got := look(); got != "" {
		t.Fatal(got)
	}
	if err := st.AddApply(ctx, store.Apply{Job: "a1", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}

	// An old agent would answer the new certificate with an error.
	if got := look(); got != "" || !strings.Contains(s.scrapeKeys.why("main"), "pg-node2") {
		t.Fatalf("%q %q", got, s.scrapeKeys.why("main"))
	}
	_, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/certs", nil, nil)
	if w, _ := out["scrape_key_waits"].(string); !strings.Contains(w, "pg-node2") {
		t.Fatalf("the page does not say it: %v", out["scrape_key_waits"])
	}

	// One exporter refuses it: VictoriaMetrics keeps what works.
	l.old = nil
	if got := look(); strings.Contains(got, pki.ScrapeCertPath) || l.subject != pki.CNController || !strings.Contains(got, "pg-node3 /app/exporters/config/certs/ca.crt") {
		t.Fatal(got)
	}
	if w := s.scrapeKeys.why("main"); !strings.Contains(w, refuses) {
		t.Fatal(w)
	}
	refuses, l.log = "", nil
	if got := look(); got != "" {
		t.Fatalf("tried again at once:\n%s", got)
	}

	clock = clock.Add(2 * time.Hour)
	got := look()
	if l.subject != pki.CNScrape || s.scrapeKeys.why("main") != "" {
		t.Fatalf("not switched:\n%s\n%s", got, s.scrapeKeys.why("main"))
	}
	order := []string{"scrape-ca.crt", "/scrape.d/main.yml", "controller reload", pki.ScrapeCertPath}
	last := -1
	for _, w := range order {
		i := strings.LastIndex(got, w)
		if i <= last {
			t.Fatalf("%s is not in its place:\n%s", w, got)
		}
		last = i
	}
	i := strings.Index(l.jobs, "main-patroni")
	if i < 0 || strings.Contains(strings.SplitN(l.jobs[i:], "- job_name", 2)[0], "cert_file") {
		t.Fatalf("Patroni is still shown a certificate it refuses:\n%s", l.jobs)
	}
	if !slices.ContainsFunc(read, func(u string) bool { return strings.Contains(u, ":9443/metrics") }) {
		t.Fatal(read)
	}

	l.log = nil
	if got := look(); got != "" {
		t.Fatalf("done, and it goes on:\n%s", got)
	}
}
