package pki

import (
	"crypto/x509"
	"encoding/pem"
	"slices"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// VictoriaMetrics reads every server, so its key must open nothing else. A
// name of its own is not enough: etcd and Patroni take any client certificate
// of the internal CA, and who writes to etcd controls PostgreSQL. The scrape
// certificate therefore comes from a CA of its own, which only the agents (for
// GET /metrics), the exporters and Loki trust.

// ScrapeCertPath is the certificate VictoriaMetrics scrapes with.
const ScrapeCertPath = scrapeDir + "/scrape.crt"

const scrapeDir = "/app/victoriametrics/config/certs"

func scrapeCA(root *ca.CA) (*ca.CA, error) { return root.Derive("PgFort Monitoring CA") }

// ScrapeTrust returns the files that make the services of a server accept the
// scrape certificate next to those of the internal CA.
func ScrapeTrust(root *ca.CA, c *spec.Cluster, s spec.Server) ([]render.File, error) {
	mon, err := scrapeCA(root)
	if err != nil {
		return nil, err
	}
	both := slices.Concat(root.PEM, []byte("\n"), mon.PEM)
	i := &issuer{ca: root}
	i.put("/app/pgfort-agent/config/certs/scrape-ca.crt", 0, 0o644, mon.PEM)
	i.put("/app/exporters/config/certs/ca.crt", render.UIDNobody, 0o644, both)
	if c.Monitoring.Loki.Enabled && s.Has(spec.RoleController) {
		i.put("/app/loki/config/certs/ca.crt", render.UIDLoki, 0o644, both)
	}
	return i.files, nil
}

// ScrapeLeaf issues the client certificate that may only read metrics.
func ScrapeLeaf(root *ca.CA) (*ca.Leaf, error) {
	mon, err := scrapeCA(root)
	if err != nil {
		return nil, err
	}
	return mon.Issue(ca.Request{CommonName: CNScrape, Usage: ca.Client})
}

// Scrape returns VictoriaMetrics' certificate and key.
func Scrape(root *ca.CA) ([]render.File, error) {
	l, err := ScrapeLeaf(root)
	if err != nil {
		return nil, err
	}
	i := &issuer{}
	i.put(scrapeDir+"/scrape.crt", render.UIDVictoriaMetrics, 0o644, l.CertPEM)
	i.put(scrapeDir+"/scrape.key", render.UIDVictoriaMetrics, 0o600, l.KeyPEM)
	return i.files, nil
}

// KeepOldScrape puts the kind of certificate that older versions used, the
// controller's own, in place of the scrape certificate in files. It is for a
// controller server that still has one: the other servers may not accept the
// new kind yet, and the controller changes it when they all do.
func KeepOldScrape(root *ca.CA, files []render.File) ([]render.File, error) {
	i := &issuer{ca: root}
	if err := i.pair(scrapeDir, "scrape", render.UIDVictoriaMetrics, ca.Request{CommonName: CNController, Usage: ca.Client}); err != nil {
		return nil, err
	}
	out := slices.Clone(files)
	for n := range out {
		for _, f := range i.files {
			if out[n].Path == f.Path {
				out[n] = f
			}
		}
	}
	return out, nil
}

// IsOldScrape reports whether a scrape certificate is of the old kind.
func IsOldScrape(certPEM []byte) bool {
	b, _ := pem.Decode(certPEM)
	if b == nil {
		return false
	}
	c, err := x509.ParseCertificate(b.Bytes)
	return err == nil && c.Subject.CommonName == CNController
}
