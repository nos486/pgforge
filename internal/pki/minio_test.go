package pki

import (
	"testing"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func TestMinIOCerts(t *testing.T) {
	root, c := setup(t)
	m := spec.Server{Name: "minio", IP: "10.10.0.7", Roles: []spec.Role{spec.RoleMinIO}}
	c.Servers = append(c.Servers, m)
	files, err := Server(root, c, m)
	if err != nil {
		t.Fatal(err)
	}
	crt, key := get(files, render.MinIOCertsDir+"/public.crt"), get(files, render.MinIOCertsDir+"/private.key")
	if crt == nil || key == nil || key.Mode != 0o600 || key.UID != render.UIDMinIO {
		t.Fatalf("MinIO certificate missing: %+v %+v", crt, key)
	}
	// pgBackRest verifies the endpoint, an IP address.
	if x := cert(t, crt.Content); len(x.IPAddresses) == 0 || x.IPAddresses[0].String() != m.IP {
		t.Fatalf("IPs %v", x.IPAddresses)
	}
	db, _ := c.Server("pg-node1")
	files, _ = Server(root, c, db)
	if get(files, render.MinIOCertsDir+"/public.crt") != nil {
		t.Fatal("MinIO certificate on a database node")
	}
}
