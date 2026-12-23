package orchestrator

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/dialer"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pki"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Conn is everything the controller needs to drive one cluster.
type Conn struct {
	Nodes map[string]Node
	Probe Prober
	// HTTP presents the controller certificate (Patroni REST API, etcd).
	HTTP *http.Client
	// Patroni, when set, replaces the REST client built from HTTP (tests).
	Patroni PatroniAPI
	// Etcd, when set, replaces the etcd membership client built from HTTP (tests).
	Etcd EtcdAPI
	// Certs issues a server's certificate set from the internal CA (a server
	// that becomes an etcd member needs etcd certificates).
	Certs func(c *spec.Cluster, s spec.Server) ([]render.File, error)
}

// PatroniAPI is implemented by *patroni.Client.
type PatroniAPI interface {
	Cluster(ctx context.Context, base string) (*patroni.Cluster, error)
	Node(ctx context.Context, base string) (*patroni.Node, error)
	Config(ctx context.Context, base string) (map[string]any, error)
	PatchConfig(ctx context.Context, base string, patch map[string]any) error
	Reload(ctx context.Context, base string) error
	Restart(ctx context.Context, base string, pendingOnly bool) error
	Switchover(ctx context.Context, base, leader, candidate string) error
	Reinitialize(ctx context.Context, base string) error
}

// Connector opens connections to clusters with the controller certificate. All
// of them share their HTTP connections, so a page does not leave one behind on
// every server each time it is opened.
type Connector struct {
	CA *ca.CA

	mu            sync.Mutex
	made          time.Time
	agents, rests *dialer.Transport
}

// certAge is how long a Connector uses one controller certificate.
const certAge = 24 * time.Hour

// transports returns the transports for the agents (TLS 1.3 only) and for the
// REST APIs of Patroni and etcd.
func (k *Connector) transports() (agents, rests *dialer.Transport, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.agents != nil && time.Since(k.made) < certAge {
		return k.agents, k.rests, nil
	}
	leaf, err := pki.Controller(k.CA)
	if err != nil {
		return nil, nil, err
	}
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		return nil, nil, err
	}
	if k.agents != nil {
		k.agents.CloseIdleConnections()
		k.rests.CloseIdleConnections()
	}
	cfg := func(minVersion uint16) *tls.Config {
		return &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: k.CA.Pool(), MinVersion: minVersion}
	}
	k.agents, k.rests, k.made = dialer.New(cfg(tls.VersionTLS13)), dialer.New(cfg(tls.VersionTLS12)), time.Now()
	return k.agents, k.rests, nil
}

// Connect builds mTLS agent clients for every server and a health prober.
func (k *Connector) Connect(c *spec.Cluster) (*Conn, error) {
	agents, rests, err := k.transports()
	if err != nil {
		return nil, err
	}
	nodes := map[string]Node{}
	for _, s := range c.Servers {
		cl := &agent.Client{BaseURL: fmt.Sprintf("https://%s:%d", s.IP, c.Network.Ports.Agent), HTTP: &http.Client{Transport: agents, Timeout: 15 * time.Minute}}
		if s.Has(spec.RoleRepo) {
			cl.Instance = c.RepoInstance()
		}
		nodes[s.Name] = cl
	}
	hc := &http.Client{Transport: rests, Timeout: 30 * time.Second}
	certs := func(c *spec.Cluster, s spec.Server) ([]render.File, error) { return pki.Server(k.CA, c, s) }
	return &Conn{Nodes: nodes, Probe: HTTPProber{Client: hc}, HTTP: hc, Certs: certs}, nil
}
