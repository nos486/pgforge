package orchestrator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pki"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Automatic certificate renewal and recovery from expired certificates
// (plan §11.16). Leaf certificates are renewed once two thirds of their life
// have passed, one server at a time, and only while the cluster is healthy.
// When they expired anyway, a rescue reaches the agents with a connection
// that accepts their expired (but CA-signed) certificates and replaces every
// certificate at once.

// ErrPaused means a renewal stopped because the cluster was not healthy or
// a backup was running. Servers done before it keep their new certificates.
type ErrPaused struct {
	Server string
	Cause  error
}

func (e *ErrPaused) Error() string {
	return fmt.Sprintf("paused before %s: %v; the next run continues", e.Server, e.Cause)
}

func (e *ErrPaused) Unwrap() error { return e.Cause }

// RenewDue reports whether a leaf certificate should be renewed now: two
// thirds of its life have passed (for the default two-year leaf, about eight
// months before it expires).
func RenewDue(notBefore, notAfter, now time.Time) bool {
	life := notAfter.Sub(notBefore)
	return life <= 0 || notAfter.Sub(now) < life/3
}

// RenewAt is when RenewDue starts to report true.
func RenewAt(notBefore, notAfter time.Time) time.Time {
	return notAfter.Add(-notAfter.Sub(notBefore) / 3)
}

// clusterHealthy checks what a certificate change could make worse: every
// etcd member healthy, a Patroni leader, and every DB member running or
// streaming.
func (x *CertReissue) clusterHealthy(ctx context.Context, r *Rollout) error {
	if len(x.Cluster.With(spec.RoleEtcd)) > 0 && !r.etcdHealthy(ctx) {
		return errors.New("etcd is not healthy")
	}
	db := x.Cluster.With(spec.RoleDB)
	if len(db) == 0 {
		return nil
	}
	if x.Patroni == nil {
		return errors.New("no Patroni client")
	}
	var st *patroni.Cluster
	var err error
	for _, s := range db {
		if st, err = x.Patroni.Cluster(ctx, r.patroniURL(s, "")); err == nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("Patroni: %w", err)
	}
	if _, ok := st.Leader(); !ok {
		return errors.New("no Patroni leader")
	}
	if st.Pause {
		return errors.New("Patroni is paused (maintenance mode)")
	}
	var bad []string
	for _, s := range db {
		m, ok := st.Member(s.Name)
		if !ok || !m.Healthy() {
			state := "missing"
			if ok {
				state = m.State
			}
			bad = append(bad, s.Name+" ("+state+")")
		}
	}
	if len(bad) > 0 {
		return errors.New("members not running: " + strings.Join(bad, ", "))
	}
	return nil
}

// backupIdle checks that no pgBackRest operation runs: a renewal restarts
// pgBackRest, which would end a running backup or restore test.
func (x *CertReissue) backupIdle(ctx context.Context) error {
	for _, s := range x.Cluster.With(spec.RoleRepo) {
		n, ok := x.Nodes[s.Name]
		if !ok {
			return fmt.Errorf("no agent for the backup server %s", s.Name)
		}
		st, err := n.BackupStatus(ctx)
		switch {
		case err != nil:
			return fmt.Errorf("could not see whether a backup runs on %s: %w", s.Name, err)
		case st == nil:
		case st.Running != "":
			return fmt.Errorf("a %s backup runs on %s", st.Running, s.Name)
		case st.RunningRepo2 != "":
			return fmt.Errorf("a %s backup on repo2 runs on %s", st.RunningRepo2, s.Name)
		case st.Testing:
			return fmt.Errorf("a restore test runs on %s", s.Name)
		}
	}
	return nil
}

// ready is the gate of automatic renewal: a healthy cluster and no backup
// running.
func (x *CertReissue) ready(ctx context.Context, r *Rollout) error {
	if err := x.clusterHealthy(ctx, r); err != nil {
		return fmt.Errorf("the cluster is not healthy: %w", err)
	}
	return x.backupIdle(ctx)
}

// Ready reports whether certificates can be renewed now: the cluster is
// healthy and no backup runs.
func (x *CertReissue) Ready(ctx context.Context) error {
	r := &Rollout{Cluster: x.Cluster, Nodes: x.Nodes, Probe: x.Probe, Options: x.Options}
	r.Options.defaults()
	return x.ready(ctx, r)
}

// Rescue replaces the certificates of every reachable server at once and
// restarts or reloads every service, for a cluster whose certificates have
// already expired: etcd cannot be healthy then, so nothing waits for health
// before the restart. It goes on past failures and reports them all at the
// end. Servers it cannot reach need the SSH path (pgforge bootstrap
// -skip-standards), then a second rescue.
func (x *CertReissue) Rescue(ctx context.Context) error {
	r := &Rollout{Cluster: x.Cluster, Nodes: x.Nodes, Probe: x.Probe, Options: x.Options, OnEvent: x.OnEvent}
	r.Options.defaults()
	var errs []error
	type done struct {
		s      spec.Server
		files  []render.File
		issued map[string]bool
	}
	var written []done
	for _, s := range x.Cluster.Servers {
		if len(x.Targets) > 0 && !slices.Contains(x.Targets, s.Name) {
			continue
		}
		files, issued, err := x.write(ctx, r, s)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		written = append(written, done{s, files, issued})
	}
	// etcd first: every member restarts with its new certificates, then the
	// cluster gets one wait to form again.
	var etcd []spec.Server
	for _, d := range written {
		if !d.s.Has(spec.RoleEtcd) {
			continue
		}
		r.emit("etcd-restart", d.s.Name, Started, "restart with the new certificate")
		if err := r.Nodes[d.s.Name].RestartContainer(ctx, "etcd"); err != nil {
			r.emit("etcd-restart", d.s.Name, Failed, err.Error())
			errs = append(errs, fmt.Errorf("etcd on %s: %w", d.s.Name, err))
			continue
		}
		r.emit("etcd-restart", d.s.Name, OK, "")
		etcd = append(etcd, d.s)
	}
	for _, s := range etcd {
		if err := r.waitFor(ctx, r.Options.EtcdTimeout, r.etcdURL(s, "/health"), etcdOK); err != nil {
			r.emit("etcd-health", s.Name, Failed, err.Error())
			errs = append(errs, fmt.Errorf("etcd on %s is not healthy: %w", s.Name, err))
		} else {
			r.emit("etcd-health", s.Name, OK, "healthy")
		}
	}
	for _, d := range written {
		issued := map[string]bool{}
		for p := range d.issued {
			if !strings.HasPrefix(p, "/app/etcd/config/certs/") {
				issued[p] = true
			}
		}
		if err := x.reload(ctx, r, d.s, issued, true); err != nil {
			errs = append(errs, err)
			continue
		}
		if err := x.check(ctx, r, d.s, d.files); err != nil {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		r.emit("rescue", "", Failed, err.Error())
		return err
	}
	r.emit("rescue", "", OK, "every server has new certificates")
	return nil
}

// toleratingExpiry verifies a server certificate against the CA, its
// usage and the host name, like the normal verification, but at a time
// inside its validity: a certificate that expired is accepted, one from
// another CA or for another host is not.
func toleratingExpiry(pool *x509.CertPool, host string) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("no server certificate")
		}
		leaf := cs.PeerCertificates[0]
		inter := x509.NewCertPool()
		for _, c := range cs.PeerCertificates[1:] {
			inter.AddCert(c)
		}
		at := time.Now()
		if at.After(leaf.NotAfter) {
			at = leaf.NotAfter.Add(-time.Minute)
		}
		_, err := leaf.Verify(x509.VerifyOptions{Roots: pool, Intermediates: inter, CurrentTime: at,
			DNSName: host, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
		return err
	}
}

func rescueTLS(cert tls.Certificate, pool *x509.CertPool, minVersion uint16, host string) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert}, MinVersion: minVersion,
		// The standard check is replaced by toleratingExpiry, which checks
		// the chain, the usage and the host name, but not the expiry.
		InsecureSkipVerify: true, //nolint:gosec
		VerifyConnection:   toleratingExpiry(pool, host),
	}
}

// rescueTransport dials TLS itself so the verification knows the host it
// connected to (no SNI is sent for an IP address).
func rescueTransport(cert tls.Certificate, pool *x509.CertPool, minVersion uint16) *http.Transport {
	return &http.Transport{IdleConnTimeout: 30 * time.Second, DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		raw, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		c := tls.Client(raw, rescueTLS(cert, pool, minVersion, host))
		if err := c.HandshakeContext(ctx); err != nil {
			raw.Close()
			return nil, err
		}
		return c, nil
	}}
}

// ConnectRescue is Connect for a cluster whose certificates expired: the
// agents, Patroni and etcd are reached even with expired certificates, as
// long as the internal CA signed them for that address.
func ConnectRescue(c *spec.Cluster, root *ca.CA) (*Conn, error) {
	leaf, err := pki.Controller(root)
	if err != nil {
		return nil, err
	}
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		return nil, err
	}
	pool := root.Pool()
	nodes := map[string]Node{}
	for _, s := range c.Servers {
		url := fmt.Sprintf("https://%s:%d", s.IP, c.Network.Ports.Agent)
		cl := &agent.Client{BaseURL: url, HTTP: &http.Client{Transport: rescueTransport(cert, pool, tls.VersionTLS13), Timeout: 15 * time.Minute}}
		if s.Has(spec.RoleRepo) {
			cl.Instance = c.RepoInstance()
		}
		nodes[s.Name] = cl
	}
	hc := &http.Client{Transport: rescueTransport(cert, pool, tls.VersionTLS12), Timeout: 30 * time.Second}
	certs := func(c *spec.Cluster, s spec.Server) ([]render.File, error) { return pki.Server(root, c, s) }
	return &Conn{Nodes: nodes, Probe: HTTPProber{Client: hc}, HTTP: hc, Certs: certs}, nil
}
