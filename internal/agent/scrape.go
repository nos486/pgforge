package agent

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"os"
	"sync"
)

// ScrapeCAFile, next to the agent's ca.crt, is the CA of the certificate that
// VictoriaMetrics scrapes with (pki.ScrapeTrust). It signs nothing else, and
// requireController lets that certificate read the metrics only.
const ScrapeCAFile = "scrape-ca.crt"

// ScrapeTrust lets clients of the scrape CA connect as well. The file is read
// at every new connection, so it takes effect without a restart.
type ScrapeTrust struct {
	Base *tls.Config
	CA   []byte // the internal CA
	File string
	Log  *slog.Logger

	mu   sync.Mutex
	last []byte
	cfg  *tls.Config
}

// ConfigForClient implements tls.Config.GetConfigForClient. Without a usable
// file the base configuration stays, which trusts the internal CA alone.
func (t *ScrapeTrust) ConfigForClient(*tls.ClientHelloInfo) (*tls.Config, error) {
	extra, err := os.ReadFile(t.File)
	if err != nil {
		return nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.last != nil && bytes.Equal(extra, t.last) {
		return t.cfg, nil
	}
	t.last, t.cfg = extra, nil
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(t.CA)
	if !pool.AppendCertsFromPEM(extra) {
		t.Log.Warn("the CA of the scrape certificate cannot be read", "file", t.File)
		return nil, nil
	}
	// One configuration for all connections, or no session could be resumed.
	t.cfg = t.Base.Clone()
	t.cfg.ClientCAs, t.cfg.GetConfigForClient = pool, nil
	return t.cfg, nil
}
