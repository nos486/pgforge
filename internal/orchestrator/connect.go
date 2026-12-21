package orchestrator

import (
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/pki"
	"github.com/nos486/pgforge/internal/spec"
)

// Connect builds mTLS agent clients for every server and a health prober,
// both presenting a freshly issued controller client certificate.
func Connect(c *spec.Cluster, root *ca.CA) (map[string]Node, Prober, error) {
	leaf, err := pki.Controller(root)
	if err != nil {
		return nil, nil, err
	}
	cert, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		return nil, nil, err
	}
	pool := root.Pool()
	nodes := map[string]Node{}
	for _, s := range c.Servers {
		url := fmt.Sprintf("https://%s:%d", s.IP, c.Network.Ports.Agent)
		nodes[s.Name] = agent.NewClient(url, cert, pool)
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, MinVersion: tls.VersionTLS12}}
	return nodes, HTTPProber{Client: &http.Client{Transport: tr, Timeout: 15 * time.Second}}, nil
}
