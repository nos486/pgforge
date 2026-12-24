package controller

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/dialer"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// Older versions gave VictoriaMetrics the controller's own certificate, whose
// key opens the whole API of every agent, and etcd. This moves an installation
// that still has it to the certificate that may only read metrics
// (pki.ScrapeTrust). No reading may be lost on the way, so every server first
// learns to accept the new certificate and is then read with it from here, and
// only after all of them answered does VictoriaMetrics get it.

// ScrapeKeyActor is the audit actor of the change.
const ScrapeKeyActor = "pgfort-scrape-key"

const (
	scrapeKeyTick  = 10 * time.Minute
	scrapeKeyRetry = time.Hour // after a failed change
)

// scrapeKeys says per cluster why its monitoring still has the old
// certificate, and when a controller server is tried again.
type scrapeKeys struct {
	mu   sync.Mutex
	wait map[string]string
	next map[string]time.Time
}

func (k *scrapeKeys) set(clusters []*spec.Cluster, why string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.wait == nil {
		k.wait = map[string]string{}
	}
	for _, c := range clusters {
		if why == "" {
			delete(k.wait, c.Name)
		} else {
			k.wait[c.Name] = why
		}
	}
}

func (k *scrapeKeys) why(cluster string) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.wait[cluster]
}

func (k *scrapeKeys) retryAt(ip string) time.Time {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.next[ip]
}

func (k *scrapeKeys) setRetry(ip string, at time.Time) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.next == nil {
		k.next = map[string]time.Time{}
	}
	k.next[ip] = at
}

// ScrapeKeyLoop limits the scrape certificate of older installations. The
// change waits until every agent is new enough.
func (s *Server) ScrapeKeyLoop(ctx context.Context) {
	if s.Connect == nil || s.CA == nil {
		return
	}
	wait := 2 * time.Minute
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = scrapeKeyTick
		if err := s.limitScrapeKeys(ctx); err != nil {
			s.Log.Warn("limit the monitoring certificate", "err", err)
		}
	}
}

// limitScrapeKeys looks at every controller server once.
func (s *Server) limitScrapeKeys(ctx context.Context) error {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	var errs []error
	for _, row := range rows {
		c := s.confirmedSpec(ctx, row.Name)
		if c == nil {
			continue // it never ran; one that shares the server is looked at below
		}
		ctrl := c.With(spec.RoleController)
		if len(ctrl) == 0 || seen[ctrl[0].IP] {
			continue
		}
		seen[ctrl[0].IP] = true
		others, err := s.SameController(c)
		if err == nil {
			err = s.limitScrapeKey(ctx, append([]*spec.Cluster{c}, others...), ctrl[0], row.Version)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.Name, err))
		}
	}
	return errors.Join(errs...)
}

func scrapeJobsPath(c *spec.Cluster) string {
	return "/app/victoriametrics/config/scrape.d/" + c.Name + ".yml"
}

// limitScrapeKey starts the change for the clusters that one VictoriaMetrics
// reads, when it still has the old certificate and every agent is ready.
func (s *Server) limitScrapeKey(ctx context.Context, clusters []*spec.Cluster, ctrl spec.Server, version int) error {
	conns := map[string]*orchestrator.Conn{}
	for _, c := range clusters {
		conn, err := s.Connect(c)
		if err != nil {
			return err
		}
		conns[c.Name] = conn
	}
	host := conns[clusters[0].Name].Nodes[ctrl.Name]
	cn, ok := host.(orchestrator.CertNode)
	if !ok {
		return nil
	}
	rctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	live, err := cn.Certs(rctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(live, func(x agent.CertInfo) bool {
		return x.Path == pki.ScrapeCertPath && x.Subject == pki.CNController
	}) {
		s.scrapeKeys.set(clusters, "")
		return nil
	}
	// A cluster without scrape jobs there is not read yet, and may be a draft.
	var paths []string
	for _, c := range clusters {
		paths = append(paths, scrapeJobsPath(c))
	}
	have, err := host.Hashes(rctx, paths)
	if err != nil {
		return err
	}
	clusters = slices.DeleteFunc(slices.Clone(clusters), func(c *spec.Cluster) bool { return have[scrapeJobsPath(c)] == "" })
	if len(clusters) == 0 {
		return nil
	}

	var old, away []string
	for _, c := range clusters {
		for _, sv := range c.Servers {
			f, err := conns[c.Name].Nodes[sv.Name].Facts(rctx)
			switch {
			case err != nil:
				away = append(away, sv.Name)
			case !f.ScrapeCert:
				old = append(old, sv.Name)
			}
		}
	}
	if len(old) > 0 {
		s.scrapeKeys.set(clusters, "the agents have to be updated first: "+strings.Join(old, ", "))
		return nil
	}
	if len(away) > 0 {
		s.scrapeKeys.set(clusters, "no answer from: "+strings.Join(away, ", "))
		return nil
	}
	if s.now().Before(s.scrapeKeys.retryAt(ctrl.IP)) {
		return nil
	}

	var names []string
	for _, c := range clusters {
		names = append(names, c.Name)
	}
	_, err = s.launchJobOn(ctx, names, ScrapeKeyActor, "certs", names[0], version, "give the monitoring a certificate that can only read metrics",
		func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
			err := s.switchScrapeKey(ctx, clusters, conns, host, ctrl, emit)
			if err != nil {
				s.scrapeKeys.setRetry(ctrl.IP, s.now().Add(scrapeKeyRetry))
				s.scrapeKeys.set(clusters, err.Error())
				return "", err
			}
			s.scrapeKeys.set(clusters, "")
			_ = s.Store.Audit(ctx, ScrapeKeyActor, "certs.scrape", strings.Join(names, ", "), "the monitoring certificate can only read metrics")
			return "", nil
		})
	var busy errBusy
	if errors.As(err, &busy) {
		return nil // the next look tries again
	}
	if err != nil {
		s.scrapeKeys.set(clusters, err.Error())
	}
	return err
}

func (s *Server) switchScrapeKey(ctx context.Context, clusters []*spec.Cluster, conns map[string]*orchestrator.Conn, host orchestrator.Node, ctrl spec.Server, emit func(orchestrator.Event)) error {
	read := s.ScrapeRead
	if read == nil {
		var err error
		if read, err = s.scrapeReader(); err != nil {
			return err
		}
	}
	step := func(stage, node string, f func() (string, error)) error {
		emit(orchestrator.Event{Stage: stage, Node: node, Status: orchestrator.Started})
		detail, err := f()
		if err != nil {
			emit(orchestrator.Event{Stage: stage, Node: node, Status: orchestrator.Failed, Detail: err.Error()})
			return fmt.Errorf("%s: %w", node, err)
		}
		emit(orchestrator.Event{Stage: stage, Node: node, Status: orchestrator.OK, Detail: detail})
		return nil
	}
	loki := false // all clusters share the one of the controller server
	for _, c := range clusters {
		loki = loki || c.Monitoring.Loki.Enabled
	}
	for _, c := range clusters {
		for _, sv := range c.Servers {
			if err := step("accept-certificate", sv.Name, func() (string, error) {
				files, err := pki.ScrapeTrust(s.CA, c, sv)
				if err != nil {
					return "", err
				}
				return "", write(ctx, conns[c.Name].Nodes[sv.Name], files)
			}); err != nil {
				return err
			}
		}
	}
	for _, c := range clusters {
		for _, sv := range c.Servers {
			if err := step("read-metrics", sv.Name, func() (string, error) { return readAll(ctx, read, scrapeURLs(c, sv)) }); err != nil {
				return err
			}
		}
	}
	if loki {
		if err := step("read-metrics", ctrl.Name, func() (string, error) {
			u := metricsURL(ctrl.IP, spec.LokiPort)
			err := read(ctx, u)
			if err == nil {
				return "Loki", nil
			}
			if notRunning(err) {
				return "Loki does not run", nil
			}
			// It reads its CA at the start only.
			if err := host.RestartContainer(ctx, "loki"); err != nil {
				return "", err
			}
			return "Loki, restarted once", until(ctx, 2*time.Minute, func() error { return read(ctx, u) })
		}); err != nil {
			return err
		}
	}
	return step("scrape-certificate", ctrl.Name, func() (string, error) {
		// The scrape jobs of older versions show the certificate to Patroni as
		// well, which would refuse this one.
		var files []render.File
		for _, c := range clusters {
			sv := c.With(spec.RoleController)[0]
			all, err := render.Server(c, sv)
			if err != nil {
				return "", err
			}
			i := slices.IndexFunc(all, func(f render.File) bool { return f.Path == scrapeJobsPath(c) })
			if i < 0 {
				return "", fmt.Errorf("no scrape jobs are rendered for %s", c.Name)
			}
			files = append(files, all[i])
		}
		if err := write(ctx, host, files); err != nil {
			return "", err
		}
		if err := host.ReloadMonitoring(ctx); err != nil {
			return "", err
		}
		pair, err := pki.Scrape(s.CA)
		if err != nil {
			return "", err
		}
		// VictoriaMetrics reads the files again by itself.
		return "VictoriaMetrics can only read metrics now", write(ctx, host, pair)
	})
}

// write writes files without secrets.
func write(ctx context.Context, n orchestrator.Node, files []render.File) error {
	req := agent.ApplyRequest{}
	for _, f := range files {
		req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
	}
	_, err := n.Apply(ctx, req)
	return err
}

// notRunning reports that nothing listens at an address.
func notRunning(err error) bool { return dialer.Silent(err) || errors.Is(err, syscall.ECONNREFUSED) }

func metricsURL(ip string, port int) string {
	return "https://" + net.JoinHostPort(ip, strconv.Itoa(port)) + "/metrics"
}

// scrapeURLs are what VictoriaMetrics reads on a server with its certificate,
// the agent first.
func scrapeURLs(c *spec.Cluster, sv spec.Server) []string {
	out := []string{metricsURL(sv.IP, c.Network.Ports.Agent), metricsURL(sv.IP, c.Network.Ports.NodeExporter)}
	if sv.Has(spec.RoleDB) {
		out = append(out, metricsURL(sv.IP, c.Network.Ports.PostgresExporter), metricsURL(sv.IP, c.Network.Ports.PgBouncerExporter))
	}
	return out
}

// readAll reads a server's metrics. An exporter that is down does not stop the
// change: it has the new CA file, and nobody reads it now either.
func readAll(ctx context.Context, read func(context.Context, string) error, urls []string) (string, error) {
	down := 0
	for i, u := range urls {
		err := read(ctx, u)
		if i > 0 && err != nil && notRunning(err) {
			down++
			continue
		}
		if err != nil {
			return "", fmt.Errorf("the new certificate cannot read %s: %w", u, err)
		}
	}
	if down > 0 {
		return fmt.Sprintf("%d of %d answer, the others do not run", len(urls)-down, len(urls)), nil
	}
	return fmt.Sprintf("%d of %d answer", len(urls), len(urls)), nil
}

// until repeats f until it succeeds or the time is over.
func until(ctx context.Context, d time.Duration, f func() error) error {
	end := time.Now().Add(d)
	for {
		err := f()
		if err == nil || time.Now().After(end) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// scrapeReader reads an address the way VictoriaMetrics will.
func (s *Server) scrapeReader() (func(context.Context, string) error, error) {
	l, err := pki.ScrapeLeaf(s.CA)
	if err != nil {
		return nil, err
	}
	cert, err := tls.X509KeyPair(l.CertPEM, l.KeyPEM)
	if err != nil {
		return nil, err
	}
	hc := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: s.CA.Pool(), MinVersion: tls.VersionTLS12}}}
	return func(ctx context.Context, url string) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("answers %s", resp.Status)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}, nil
}
