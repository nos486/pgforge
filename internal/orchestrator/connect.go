package orchestrator

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pki"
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
}

// PatroniAPI is implemented by *patroni.Client.
type PatroniAPI interface {
	Cluster(ctx context.Context, base string) (*patroni.Cluster, error)
	Config(ctx context.Context, base string) (map[string]any, error)
	PatchConfig(ctx context.Context, base string, patch map[string]any) error
	Reload(ctx context.Context, base string) error
	Restart(ctx context.Context, base string, pendingOnly bool) error
	Switchover(ctx context.Context, base, leader, candidate string) error
	Reinitialize(ctx context.Context, base string) error
}

// Connect builds mTLS agent clients for every server and a health prober,
// both presenting a freshly issued controller client certificate.
func Connect(c *spec.Cluster, root *ca.CA) (*Conn, error) {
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
		nodes[s.Name] = agent.NewClient(url, cert, pool)
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, MinVersion: tls.VersionTLS12}}
	hc := &http.Client{Transport: tr, Timeout: 30 * time.Second}
	return &Conn{Nodes: nodes, Probe: HTTPProber{Client: hc}, HTTP: hc}, nil
}
