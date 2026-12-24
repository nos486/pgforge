package pki

import (
	"bytes"
	"crypto/x509"
	"slices"
	"testing"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/render"
)

func client(pool *x509.CertPool, c *x509.Certificate) error {
	_, err := c.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	return err
}

// etcd, Patroni and pgBackRest trust the internal CA alone, so the scrape
// certificate must not come from it; the exporters accept both.
func TestScrapeCertificateIsNotOfTheInternalCA(t *testing.T) {
	root, c := setup(t)
	c.Monitoring.Loki.Enabled = true
	s, _ := c.Server("controller")
	files, err := Server(root, c, s)
	if err != nil {
		t.Fatal(err)
	}
	scrape := cert(t, get(files, ScrapeCertPath).Content)
	if scrape.Subject.CommonName != CNScrape || client(root.Pool(), scrape) == nil {
		t.Fatalf("%s is good for every service of the internal CA", scrape.Subject)
	}
	ctl, _ := Controller(root)
	for _, p := range []string{"/app/exporters/config/certs/ca.crt", "/app/loki/config/certs/ca.crt"} {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(get(files, p).Content)
		if err := client(pool, scrape); err != nil {
			t.Errorf("%s: %v", p, err)
		}
		if err := client(pool, ctl.Cert); err != nil {
			t.Errorf("%s refuses the internal CA: %v", p, err)
		}
	}
	for _, sv := range c.Servers {
		all, err := Server(root, c, sv)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range []string{"etcd", "postgres", "pgbackrest", "pgbouncer", "haproxy", "victoriametrics", "pgfort-agent"} {
			if f := get(all, "/app/"+d+"/config/certs/ca.crt"); f != nil && !bytes.Equal(f.Content, root.PEM) {
				t.Errorf("%s on %s trusts more than the internal CA", d, sv.Name)
			}
		}
		if get(all, "/app/pgfort-agent/config/certs/scrape-ca.crt") == nil {
			t.Errorf("%s: no scrape CA for the agent", sv.Name)
		}
	}

	// The key of the scrape CA is not kept: it must come out the same.
	a, _ := ScrapeTrust(root, c, s)
	b, _ := ScrapeTrust(root, c, s)
	if !bytes.Equal(a[0].Content, b[0].Content) {
		t.Error("the scrape CA changes from call to call")
	}
	other, _ := ca.New("test")
	if x, _ := ScrapeTrust(other, c, s); bytes.Equal(a[0].Content, x[0].Content) {
		t.Error("two installations have one scrape CA")
	}

	old, err := KeepOldScrape(root, files)
	if err != nil || len(old) != len(files) || !IsOldScrape(get(old, ScrapeCertPath).Content) || IsOldScrape(get(files, ScrapeCertPath).Content) {
		t.Fatal("the old kind is not kept", err)
	}
	for _, f := range old {
		if i := slices.IndexFunc(files, func(x render.File) bool { return x.Path == f.Path }); files[i].Mode != f.Mode || files[i].UID != f.UID {
			t.Errorf("%s has another owner or mode", f.Path)
		}
	}
}
