package pki

import (
	"crypto/x509"
	"testing"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func TestLokiCerts(t *testing.T) {
	root, c := setup(t)
	ctrl, _ := c.Server("controller")
	db, _ := c.Server("pg-node1")
	files, err := Server(root, c, db)
	if err != nil {
		t.Fatal(err)
	}
	if get(files, "/app/alloy/config/certs/client.crt") != nil {
		t.Fatal("shipper certificate while Loki is off")
	}

	c.Monitoring.Loki = spec.LokiSettings{Enabled: true}
	c.ApplyDefaults()
	files, err = Server(root, c, db)
	if err != nil {
		t.Fatal(err)
	}
	cl := get(files, "/app/alloy/config/certs/client.crt")
	if cl == nil || get(files, "/app/alloy/config/certs/client.key").Mode != 0o600 || get(files, "/app/alloy/config/certs/ca.crt") == nil {
		t.Fatal("no shipper certificate")
	}
	x := cert(t, cl.Content)
	if x.Subject.CommonName != CNLogShipper || x.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
		t.Fatalf("shipper %v %v", x.Subject, x.ExtKeyUsage)
	}
	if get(files, "/app/loki/config/certs/server.crt") != nil {
		t.Fatal("Loki server certificate on a DB node")
	}
	files, err = Server(root, c, ctrl)
	if err != nil {
		t.Fatal(err)
	}
	sv := get(files, "/app/loki/config/certs/server.crt")
	if sv == nil || sv.UID != render.UIDLoki || get(files, "/app/loki/config/certs/server.key").UID != render.UIDLoki {
		t.Fatalf("Loki server certificate: %+v", sv)
	}
	x = cert(t, sv.Content)
	if len(x.IPAddresses) == 0 || x.IPAddresses[0].String() != ctrl.IP {
		t.Fatalf("Loki certificate IPs %v", x.IPAddresses)
	}
}
