package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/registry"
)

// registryGatewayFlags configure the authenticating front of the internal
// registry (plan §13b.1). The registry container itself publishes no port;
// every pull and push passes this gateway.
type registryGatewayFlags struct {
	listen   string
	cert     string
	key      string
	hostname string
}

func (f *registryGatewayFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.listen, "registry-listen", "", "address of the registry gateway, e.g. :5000 (empty disables it)")
	fs.StringVar(&f.cert, "registry-cert", "", "gateway TLS certificate (default: issued from the internal CA)")
	fs.StringVar(&f.key, "registry-key", "", "gateway TLS key")
	fs.StringVar(&f.hostname, "registry-hostname", "registry.pgforge.local", "name the nodes reach the registry by")
}

func (f *registryGatewayFlags) server(ctx context.Context, dataDir, backend string, srv *controller.Server, log *slog.Logger) (*http.Server, error) {
	if f.listen == "" || backend == "" {
		return nil, nil
	}
	u, err := url.Parse(backend)
	if err != nil {
		return nil, err
	}
	oc := &ownCert{log: log, name: "registry gateway", files: func() (string, string, error) {
		if f.cert != "" && f.key != "" {
			return f.cert, f.key, nil
		}
		host, _ := os.Hostname()
		return issuedCert(dataDir, "registry-gateway", ca.Request{CommonName: f.hostname,
			DNSNames: []string{f.hostname, host, "localhost"}, IPs: []string{"127.0.0.1"}, Usage: ca.Server})
	}}
	if err := oc.renew(); err != nil {
		return nil, err
	}
	go oc.keep(ctx)
	gw := &registry.Gateway{
		Backend:   u,
		Transport: &http.Transport{ResponseHeaderTimeout: 5 * time.Minute, MaxIdleConnsPerHost: 16},
		Health:    controller.LocalMonitoring(),
		Authorize: srv.RegistryAuthorize,
		ReadOnly:  srv.RegistryReadOnly,
		Audit: func(who, action, target, detail string) {
			if err := srv.Store.Audit(context.Background(), who, action, target, detail); err != nil {
				log.Warn("registry audit", "err", err)
			}
		},
	}
	return &http.Server{Addr: f.listen, Handler: gw, ReadHeaderTimeout: 10 * time.Second,
		TLSConfig: oc.tls()}, nil
}
