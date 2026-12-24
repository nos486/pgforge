package orchestrator

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/spec"
)

func TestRenewDue(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	cases := []struct {
		name      string
		from, end time.Time
		want      bool
	}{
		{"fresh two-year leaf", now.Add(-day), now.Add(729 * day), false},
		{"two-year leaf, 300 days left", now.Add(-430 * day), now.Add(300 * day), false},
		{"two-year leaf, 200 days left", now.Add(-530 * day), now.Add(200 * day), true},
		{"two-hour lab leaf, 30 minutes left", now.Add(-90 * time.Minute), now.Add(30 * time.Minute), true},
		{"two-hour lab leaf, 50 minutes left", now.Add(-70 * time.Minute), now.Add(50 * time.Minute), false},
		{"expired", now.Add(-800 * day), now.Add(-day), true},
	}
	for _, c := range cases {
		if got := RenewDue(c.from, c.end, now); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}

// issueAt signs a server certificate for 127.0.0.1 with fixed dates.
func issueAt(t *testing.T, root *ca.CA, from, to time.Time) tls.Certificate {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "node"},
		NotBefore: from, NotAfter: to, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, root.Cert, key.Public(), root.Key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestRescueTLSAcceptsOnlyExpiredCertificatesOfTheCA(t *testing.T) {
	root, other := oldCA(t, "PgFort test CA"), oldCA(t, "another CA")
	client, err := pkiClient(root)
	if err != nil {
		t.Fatal(err)
	}
	get := func(srvCert tls.Certificate, tolerant bool) error {
		ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		ts.TLS = &tls.Config{Certificates: []tls.Certificate{srvCert}}
		ts.StartTLS()
		defer ts.Close()
		tr := &http.Transport{TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{client}, RootCAs: root.Pool()}}
		if tolerant {
			tr = rescueTransport(client, root.Pool(), tls.VersionTLS12)
		}
		hc := &http.Client{Transport: tr}
		resp, err := hc.Get(ts.URL)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}
	now := time.Now()
	expired := issueAt(t, root, now.Add(-400*24*time.Hour), now.Add(-24*time.Hour))
	if err := get(expired, false); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("normal client accepted an expired certificate: %v", err)
	}
	if err := get(expired, true); err != nil {
		t.Fatalf("rescue client refused an expired certificate of the CA: %v", err)
	}
	if err := get(issueAt(t, root, now.Add(-time.Hour), now.Add(time.Hour)), true); err != nil {
		t.Fatalf("valid certificate: %v", err)
	}
	if err := get(issueAt(t, other, now.Add(-400*24*time.Hour), now.Add(-24*time.Hour)), true); err == nil {
		t.Fatal("rescue client accepted a certificate of another CA")
	}
	// Signed by the CA for another address.
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(7), NotBefore: now.Add(-48 * time.Hour), NotAfter: now.Add(-24 * time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("10.9.9.9")}}
	der, _ := x509.CreateCertificate(rand.Reader, tmpl, root.Cert, key.Public(), root.Key)
	if err := get(tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, true); err == nil {
		t.Fatal("rescue client accepted a certificate for another address")
	}
}

// oldCA is a CA created three years ago, like one that signed leaves which
// have expired since.
func oldCA(t *testing.T, cn string) *ca.CA {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-3 * 365 * 24 * time.Hour), NotAfter: time.Now().Add(7 * 365 * 24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return &ca.CA{Cert: cert, Key: key}
}

func pkiClient(root *ca.CA) (tls.Certificate, error) {
	l, err := root.Issue(ca.Request{CommonName: "pgfort-controller", Usage: ca.Client})
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.X509KeyPair(l.CertPEM, l.KeyPEM)
}

func TestRenewalPausesWhenTheClusterIsNotHealthy(t *testing.T) {
	rw, nodes := newRotWorld(t)
	root, _ := ca.New("test CA")
	db := rw.c.With(spec.RoleDB)
	rw.stopped = db[1].Name
	x := &CertReissue{Cluster: rw.c, Nodes: nodes, Probe: rw, CA: root, Patroni: rotPatroni{rw, ""}, HealthGate: true,
		Options: Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second}}
	if err := x.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), db[1].Name) {
		t.Fatalf("health: %v", err)
	}
	err := x.Run(context.Background())
	var paused *ErrPaused
	if !errors.As(err, &paused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}
	for _, l := range rw.log {
		if strings.HasPrefix(l, "files ") {
			t.Fatalf("certificates written on an unhealthy cluster: %v", rw.log)
		}
	}
	rw.stopped = ""
	if err := x.Run(context.Background()); err != nil {
		t.Fatalf("healthy cluster: %v", err)
	}
}

func TestRenewalWaitsForARunningBackup(t *testing.T) {
	rw, nodes := newRotWorld(t)
	if len(rw.c.With(spec.RoleRepo)) == 0 {
		t.Skip("the test cluster has no backup repository")
	}
	root, _ := ca.New("test CA")
	rw.backup = "full"
	x := &CertReissue{Cluster: rw.c, Nodes: nodes, Probe: rw, CA: root, Patroni: rotPatroni{rw, ""}, HealthGate: true,
		Options: Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second}}
	err := x.Run(context.Background())
	var paused *ErrPaused
	if !errors.As(err, &paused) || !strings.Contains(err.Error(), "full backup runs") {
		t.Fatalf("want a pause for the backup, got %v", err)
	}
	for _, l := range rw.log {
		if strings.HasPrefix(l, "files ") {
			t.Fatalf("certificates written during a backup: %v", rw.log)
		}
	}
	rw.backup = ""
	if err := x.Run(context.Background()); err != nil {
		t.Fatalf("after the backup: %v", err)
	}
}

func TestRescueWritesEverythingThenRestartsEtcdTogether(t *testing.T) {
	rw, nodes := newRotWorld(t)
	root, _ := ca.New("test CA")
	// Patroni was stopped by the expired certificates: the gate would stop a
	// renewal, the rescue goes on.
	rw.stopped = rw.c.With(spec.RoleDB)[1].Name
	x := &CertReissue{Cluster: rw.c, Nodes: nodes, Probe: rw, CA: root, Patroni: rotPatroni{rw, ""},
		Options: Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second}}
	if err := x.Rescue(context.Background()); err != nil {
		t.Fatalf("%v\n%v", err, rw.log)
	}
	lastFiles, firstRestart := -1, len(rw.log)
	for i, l := range rw.log {
		if strings.HasPrefix(l, "files ") {
			lastFiles = i
		}
		if strings.HasPrefix(l, "restart ") && strings.HasSuffix(l, " etcd") && i < firstRestart {
			firstRestart = i
		}
	}
	if lastFiles > firstRestart {
		t.Fatalf("etcd restarted before every server had its certificates: %v", rw.log)
	}
	etcd := rw.c.With(spec.RoleEtcd)
	lastEtcd := -1
	for _, s := range etcd {
		if i := rw.index("restart " + s.Name + " etcd"); i < 0 {
			t.Fatalf("etcd on %s not restarted", s.Name)
		} else if i > lastEtcd {
			lastEtcd = i
		}
	}
	for _, s := range rw.c.With(spec.RoleDB) {
		if i := rw.index("patroni-reload " + s.Name); i < lastEtcd {
			t.Errorf("Patroni on %s reloaded before every etcd member restarted", s.Name)
		}
	}
}

type scrapeCertNode struct {
	Node
	subject string
}

func (n scrapeCertNode) Certs(context.Context) ([]agent.CertInfo, error) {
	return []agent.CertInfo{{Path: pki.ScrapeCertPath, Subject: n.subject}}, nil
}

// A renewal must not bring the limited scrape certificate before the other
// servers accept it, nor take it back afterwards.
func TestReissueKeepsTheKindOfScrapeCertificate(t *testing.T) {
	root, _ := ca.New("test CA")
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ctrl := c.With(spec.RoleController)[0]
	files, err := pki.Server(root, c, ctrl)
	if err != nil {
		t.Fatal(err)
	}
	x := &CertReissue{Cluster: c, CA: root}
	for _, cn := range []string{pki.CNController, pki.CNScrape} {
		got, err := x.sameScrape(context.Background(), scrapeCertNode{subject: cn}, files)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range got {
			if f.Path == pki.ScrapeCertPath && pki.IsOldScrape(f.Content) != (cn == pki.CNController) {
				t.Errorf("a server with %s got the other kind", cn)
			}
		}
	}
}
