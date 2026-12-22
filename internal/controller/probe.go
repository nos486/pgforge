package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nos486/pgforge/internal/spec"
)

// probeTimeout bounds one probe: a client would have given up as well.
const probeTimeout = 5 * time.Second

// probeResult is the newest probe of one client entry (rw or ro) of a cluster.
type probeResult struct {
	Cluster, Service string
	Up               bool
	Took             time.Duration
	At, LastOK       time.Time
	Err              string
}

type probeCache struct {
	mu sync.Mutex
	m  map[[2]string]probeResult
}

func (p *probeCache) all() []probeResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]probeResult, 0, len(p.m))
	for _, r := range p.m {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Cluster != out[j].Cluster {
			return out[i].Cluster < out[j].Cluster
		}
		return out[i].Service > out[j].Service // rw first
	})
	return out
}

// ProbeLoop connects to every cluster the way an application does, through
// the virtual IP, HAProxy and PgBouncer, until ctx ends. It is the only check
// that notices when all parts look healthy but clients cannot write.
func (s *Server) ProbeLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.probeAll(ctx)
		select {
		case <-ctx.Done():
			// A fenced controller has no say about the clusters any more.
			s.probes.mu.Lock()
			s.probes.m = nil
			s.probes.mu.Unlock()
			return
		case <-t.C:
		}
	}
}

// probeTargets are the entries worth probing. A DR site has no writable
// primary, and one server has no replicas for the read-only entry.
func probeTargets(c *spec.Cluster) map[string]int {
	out := map[string]int{}
	if c.Network.VIP == "" || len(c.With(spec.RoleLB)) == 0 {
		return out
	}
	if c.DR.StandbyOf == nil {
		out["rw"] = c.Network.Ports.RW
	}
	if len(c.With(spec.RoleDB)) > 1 {
		out["ro"] = c.Network.Ports.RO
	}
	return out
}

func (s *Server) probeAll(ctx context.Context) {
	if s.CA == nil {
		return
	}
	applied, _, err := s.Store.LatestApplies(ctx)
	if err != nil {
		return
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	var wg sync.WaitGroup
	seen := map[[2]string]bool{}
	for _, row := range rows {
		if _, ok := applied[row.Name]; !ok {
			continue // nothing is installed yet
		}
		c, err := s.loadSpec(ctx, row.Name)
		if err != nil {
			continue
		}
		sec, err := s.Store.Secrets(ctx, row.Name)
		if err != nil {
			continue
		}
		for service, port := range probeTargets(c) {
			key := [2]string{row.Name, service}
			seen[key] = true
			wg.Go(func() {
				start := time.Now()
				err := probe(ctx, net.JoinHostPort(c.Network.VIP, fmt.Sprint(port)), sec["pg_monitor"], s.CA.Pool(), service == "rw")
				if ctx.Err() != nil {
					return
				}
				r := probeResult{Cluster: row.Name, Service: service, Up: err == nil, Took: time.Since(start), At: time.Now()}
				s.probes.mu.Lock()
				defer s.probes.mu.Unlock()
				if s.probes.m == nil {
					s.probes.m = map[[2]string]probeResult{}
				}
				old := s.probes.m[key]
				r.LastOK = old.LastOK
				if err == nil {
					r.LastOK = r.At
				} else {
					r.Err = err.Error()
				}
				if s.Log != nil && r.Err != "" && (old.Up || old.At.IsZero()) {
					s.Log.Warn("clients cannot use the cluster", "cluster", row.Name, "service", service, "error", r.Err)
				}
				s.probes.m[key] = r
			})
		}
	}
	wg.Wait()
	s.probes.mu.Lock()
	for k := range s.probes.m {
		if !seen[k] {
			delete(s.probes.m, k) // removed, or without this entry now
		}
	}
	s.probes.mu.Unlock()
}

// probe logs in and runs one transaction. The write leaves only a WAL record
// (no table, no rows) and commits like any other, so it also waits for a
// synchronous standby.
func probe(ctx context.Context, addr, password string, roots *x509.CertPool, write bool) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	cfg, err := pgconn.ParseConfig("")
	if err != nil {
		return err
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	p, err := net.LookupPort("tcp", port)
	if err != nil {
		return err
	}
	// Nothing may come from PG* variables of the controller's environment.
	cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = host, uint16(p), "pgforge_monitor", password, "postgres"
	cfg.Fallbacks, cfg.RuntimeParams, cfg.ConnectTimeout = nil, map[string]string{}, probeTimeout
	cfg.TLSConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		// PgBouncer's certificate names its server and not the virtual IP, so
		// the chain is checked against the internal CA and the name is not.
		InsecureSkipVerify: true, //nolint:gosec // verified in VerifyConnection
		VerifyConnection: func(cs tls.ConnectionState) error {
			o := x509.VerifyOptions{Roots: roots, Intermediates: x509.NewCertPool()}
			for _, c := range cs.PeerCertificates[1:] {
				o.Intermediates.AddCert(c)
			}
			_, err := cs.PeerCertificates[0].Verify(o)
			return err
		},
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(cctx)
	}()
	sql := "SELECT 1"
	if write {
		sql = "SELECT pg_logical_emit_message(true, 'pgforge', 'probe')"
	}
	_, err = conn.Exec(ctx, sql).ReadAll()
	return err
}

// probeMetrics are the series of the ClusterWriteFailed, ClusterReadFailed
// and ClusterSlowForClients alerts.
func (s *Server) probeMetrics(w io.Writer) {
	rs := s.probes.all()
	series := func(name, help string, v func(r probeResult) float64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
		for _, r := range rs {
			fmt.Fprintf(w, "%s{cluster=%q,service=%q} %g\n", name, r.Cluster, r.Service, v(r))
		}
	}
	series("pgforge_probe_up", "1 if a client can use the cluster through the virtual IP (rw: a committed write, ro: a read).",
		func(r probeResult) float64 { return float64(b2i(r.Up)) })
	series("pgforge_probe_duration_seconds", "Time to connect, log in and run one transaction.",
		func(r probeResult) float64 { return r.Took.Seconds() })
	series("pgforge_probe_timestamp_seconds", "When the last probe ended.",
		func(r probeResult) float64 { return float64(r.At.Unix()) })
}
