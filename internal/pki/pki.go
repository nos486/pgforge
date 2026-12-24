// Package pki issues the certificate set of every server from the internal CA
// (plan §14: TLS everywhere, mTLS for etcd, agent, pgBackRest and Patroni's
// unsafe REST calls) and places it where the rendered configs expect it.
package pki

import (
	"fmt"
	"io/fs"
	"sort"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// Client certificate common names. Services authorize by these names.
const (
	CNController       = "pgfort-controller"
	CNPatroniCtl       = "patroni-ctl"
	CNEtcdClient       = "etcd-client"
	CNHAProxy          = "haproxy"
	CNPgBackRestClient = "pgbackrest-client" // DB nodes → repo
	CNPgBackRestRepo   = "pgbackrest-repo"   // repo → DB nodes
	CNLogShipper       = "log-shipper"       // Alloy → Loki (monitoring.loki)
	CNScrape           = "pgfort-scrape"     // VictoriaMetrics → agents, exporters, Loki (scrape.go)
)

type issuer struct {
	ca    *ca.CA
	files []render.File
}

func (i *issuer) put(path string, uid int, mode fs.FileMode, content []byte) {
	i.files = append(i.files, render.File{Path: path, Mode: mode, UID: uid, GID: uid, Content: content})
}

// pair issues a certificate and writes dir/name.crt and dir/name.key.
func (i *issuer) pair(dir, name string, uid int, req ca.Request) error {
	l, err := i.ca.Issue(req)
	if err != nil {
		return fmt.Errorf("%s/%s: %w", dir, name, err)
	}
	i.put(dir+"/"+name+".crt", uid, 0o644, l.CertPEM)
	i.put(dir+"/"+name+".key", uid, 0o600, l.KeyPEM)
	return nil
}

// pem issues a certificate and writes cert+key in one file (HAProxy format).
func (i *issuer) pem(path string, uid int, req ca.Request) error {
	l, err := i.ca.Issue(req)
	if err != nil {
		return err
	}
	i.put(path, uid, 0o600, append(append([]byte{}, l.CertPEM...), l.KeyPEM...))
	return nil
}

func host(s spec.Server, u ca.Usage) ca.Request {
	return ca.Request{CommonName: s.Name, DNSNames: []string{s.Name}, IPs: []string{s.IP, "127.0.0.1"}, Usage: u}
}

// Server issues every certificate one server needs.
func Server(root *ca.CA, c *spec.Cluster, s spec.Server) ([]render.File, error) {
	i := &issuer{ca: root}
	const (
		pg     = render.UIDPostgres
		etcd   = render.UIDEtcd
		bouncr = render.UIDPgBouncer
		hap    = render.UIDHAProxy
	)
	steps := []func() error{
		func() error {
			trust, err := ScrapeTrust(root, c, s)
			if err != nil {
				return err
			}
			i.files = append(i.files, trust...)
			i.put("/app/pgfort-agent/config/certs/ca.crt", 0, 0o644, root.PEM)
			return i.pair("/app/pgfort-agent/config/certs", "agent", 0, host(s, ca.Server))
		},
		func() error {
			// Exporters: TLS server certificate; scrapes need a client
			// certificate (ScrapeTrust writes their ca.crt).
			return i.pair("/app/exporters/config/certs", "exporter", render.UIDNobody, host(s, ca.Server))
		},
	}
	if s.Has(spec.RoleDB) {
		d := "/app/postgres/config/certs"
		steps = append(steps,
			func() error { i.put(d+"/ca.crt", pg, 0o644, root.PEM); return nil },
			func() error {
				req := host(s, ca.ServerClient)
				if len(c.DR.SiteNets) > 0 && c.Network.VIP != "" {
					// The other site's standby_leader connects to the VIP
					// with sslmode verify-full (plan §11.24).
					req.IPs = append(req.IPs, c.Network.VIP)
				}
				return i.pair(d, "server", pg, req)
			},
			func() error { return i.pair(d, "patroni-api", pg, host(s, ca.Server)) },
			func() error {
				return i.pair(d, "patroni-ctl", pg, ca.Request{CommonName: CNPatroniCtl, Usage: ca.Client})
			},
			func() error {
				return i.pair(d, "etcd-client", pg, ca.Request{CommonName: CNEtcdClient, Usage: ca.Client})
			},
			func() error {
				b := "/app/pgbouncer/config/certs"
				i.put(b+"/ca.crt", bouncr, 0o644, root.PEM)
				return i.pair(b, "server", bouncr, host(s, ca.Server))
			},
			func() error {
				b := "/app/pgbackrest/config/certs"
				i.put(b+"/ca.crt", pg, 0o644, root.PEM)
				if err := i.pair(b, "server", pg, host(s, ca.Server)); err != nil {
					return err
				}
				return i.pair(b, "client", pg, ca.Request{CommonName: CNPgBackRestClient, Usage: ca.Client})
			},
		)
	}
	if s.Has(spec.RoleRepo) {
		b := c.RepoDir() + "/config/certs"
		steps = append(steps, func() error {
			i.put(b+"/ca.crt", pg, 0o644, root.PEM)
			if err := i.pair(b, "server", pg, host(s, ca.Server)); err != nil {
				return err
			}
			return i.pair(b, "client", pg, ca.Request{CommonName: CNPgBackRestRepo, Usage: ca.Client})
		})
	}
	if s.Has(spec.RoleEtcd) {
		d := "/app/etcd/config/certs"
		steps = append(steps,
			func() error { i.put(d+"/ca.crt", etcd, 0o644, root.PEM); return nil },
			// etcd's JSON gateway (the API Patroni uses) connects to its own
			// listener with this certificate, so it must be valid as a client too.
			func() error { return i.pair(d, "server", etcd, host(s, ca.ServerClient)) },
			func() error { return i.pair(d, "peer", etcd, host(s, ca.ServerClient)) },
		)
	}
	if s.Has(spec.RoleLB) && c.Entry.Enabled {
		steps = append(steps, func() error {
			b := "/app/" + spec.EntryProject + "/config/certs"
			i.put(b+"/ca.crt", bouncr, 0o644, root.PEM)
			req := host(s, ca.Server)
			req.IPs = append(req.IPs, c.Network.VIP)
			return i.pair(b, "server", bouncr, req)
		})
	}
	if s.Has(spec.RoleLB) {
		d := "/app/haproxy/config/certs"
		steps = append(steps,
			func() error { i.put(d+"/ca.crt", hap, 0o644, root.PEM); return nil },
			func() error {
				return i.pem(d+"/haproxy-client.pem", hap, ca.Request{CommonName: CNHAProxy, Usage: ca.Client})
			},
			func() error { return i.pem(d+"/haproxy-server.pem", hap, host(s, ca.Server)) },
		)
	}
	if s.Has(spec.RoleController) {
		reg := c.Images.Registry
		host := reg
		for j := 0; j < len(reg); j++ {
			if reg[j] == ':' {
				host = reg[:j]
			}
		}
		steps = append(steps, func() error {
			i.put("/app/victoriametrics/config/certs/ca.crt", render.UIDVictoriaMetrics, 0o644, root.PEM)
			files, err := Scrape(root)
			i.files = append(i.files, files...)
			return err
		}, func() error {
			i.put("/app/registry/config/certs/ca.crt", 1003, 0o644, root.PEM)
			return i.pair("/app/registry/config/certs", "registry", 1003, ca.Request{CommonName: host, DNSNames: []string{host}, IPs: []string{s.IP}, Usage: ca.Server})
		})
	}
	if s.Has(spec.RoleMinIO) {
		// MinIO reads public.crt and private.key from its --certs-dir.
		steps = append(steps, func() error {
			l, err := i.ca.Issue(host(s, ca.Server))
			if err != nil {
				return fmt.Errorf("minio: %w", err)
			}
			d := render.MinIOCertsDir
			i.put(d+"/public.crt", render.UIDMinIO, 0o644, l.CertPEM)
			i.put(d+"/private.key", render.UIDMinIO, 0o600, l.KeyPEM)
			return nil
		})
	}
	if c.Monitoring.Loki.Enabled {
		steps = append(steps, func() error {
			d := "/app/alloy/config/certs"
			i.put(d+"/ca.crt", 0, 0o644, root.PEM)
			return i.pair(d, "client", 0, ca.Request{CommonName: CNLogShipper, Usage: ca.Client})
		})
		if s.Has(spec.RoleController) {
			steps = append(steps, func() error {
				d := "/app/loki/config/certs"
				return i.pair(d, "server", render.UIDLoki, host(s, ca.Server))
			})
		}
	}
	for _, f := range steps {
		if err := f(); err != nil {
			return nil, err
		}
	}
	sort.Slice(i.files, func(a, b int) bool { return i.files[a].Path < i.files[b].Path })
	return i.files, nil
}

// Controller issues the controller's client certificate, used for the agent
// API, Patroni's unsafe REST endpoints and etcd.
func Controller(root *ca.CA) (*ca.Leaf, error) {
	return root.Issue(ca.Request{CommonName: CNController, Usage: ca.Client, Validity: ca.LeafValidity})
}
