package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func withEntry(t *testing.T) *spec.Cluster {
	c := example(t)
	c.PgBouncer.Databases = []spec.PgBouncerDB{{Name: "reports", PoolMode: "session"}, {Name: "orders", PoolSize: 7}}
	c.Entry = spec.Entry{Enabled: true, Routes: []spec.EntryRoute{
		{Database: "orders", Cluster: "small-one", Host: "10.50.0.101", Port: 5432, PoolMode: "transaction", PoolSize: 50}}}
	c.ApplyDefaults()
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatal(fs)
	}
	return c
}

func TestEntry(t *testing.T) {
	c := withEntry(t)
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	dir := "/app/" + spec.EntryProject
	for _, sv := range c.Servers {
		if lb := sv.Has(spec.RoleLB); (find(all[sv.Name], dir+"/docker-compose.yml") != nil) != lb {
			t.Errorf("%s: pooler rendered: %v", sv.Name, !lb)
		}
	}
	lb := c.With(spec.RoleLB)
	files := all[lb[0].Name]
	ini, users := string(find(files, dir+"/config/pgbouncer.ini").Content), string(find(files, dir+"/config/userlist.txt").Content)
	role, alias := spec.EntryRole("small-one"), spec.EntryAlias("small-one")
	for _, want := range []string{
		"\norders = host=10.50.0.101 port=5432 auth_user=" + role + " auth_dbname=" + alias + " pool_size=50 pool_mode=transaction\n",
		"\n" + alias + " = host=10.50.0.101 port=5432 dbname=postgres auth_user=" + role,
		"\nreports = host=" + c.Network.VIP + " port=5432 auth_user=pgforge_entry_main auth_dbname=pgforge_auth_main pool_mode=session\n",
		"\n* = host=" + c.Network.VIP + " ",
	} {
		if !strings.Contains(ini, want) {
			t.Errorf("no %q in\n%s", want, ini)
		}
	}
	if strings.Count(ini, "\norders = ") != 1 {
		t.Errorf("a database with a route is listed once:\n%s", ini)
	}
	if !strings.Contains(users, `"`+role+`" "`+Secret(spec.EntrySecret("small-one"))+`"`) || len(SecretNames([]byte(users))) != 2 {
		t.Errorf("%s", users)
	}
	cfg := string(find(files, "/app/haproxy/config/haproxy.cfg").Content)
	if !strings.Contains(cfg, "server "+lb[0].Name+" "+lb[0].IP+":6435\n    server "+lb[1].Name+" "+lb[1].IP+":6435 backup\n") {
		t.Errorf("%s", cfg)
	}
}

// Nothing of it exists before it is turned on.
func TestEntryOff(t *testing.T) {
	c := example(t)
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for name, files := range all {
		for _, f := range files {
			if strings.Contains(string(f.Content), "entry") && !strings.Contains(string(f.Content), "client entry") || strings.Contains(f.Path, spec.EntryProject) {
				t.Errorf("%s: %s", name, f.Path)
			}
		}
	}
}

// A cluster that the shared address of another one leads to lets it in.
func TestEntrySources(t *testing.T) {
	c := example(t)
	c.Network.EntrySources = []string{"10.99.0.21", "10.99.0.22"}
	c.HAProxy.AllowedNetworks = []string{"10.20.0.0/16"}
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	files := all[c.With(spec.RoleLB)[0].Name]
	if s := string(find(files, NftablesPath).Content); !strings.Contains(s, "dport 5432 ip saddr @entry_sources accept") {
		t.Errorf("%s", s)
	}
	if s := string(find(files, "/app/haproxy/config/haproxy.cfg").Content); !strings.Contains(s, "10.99.0.21 10.99.0.22 }") {
		t.Errorf("%s", s)
	}
}

// While a database moves away, the servers it moves to may read it.
func TestMoveReaders(t *testing.T) {
	c := example(t)
	plain, _ := DCSConfig(c)
	if strings.Contains(string(plain), "ignore_slots") || strings.Contains(string(plain), spec.MoveRole) {
		t.Error("a cluster without a move has traces of one")
	}
	c.Network.MoveReaders = []string{"10.99.0.11", "10.99.0.12"}
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatal(fs)
	}
	cfg, err := DCSConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"ignore_slots":[{"plugin":"pgoutput","type":"logical"}]`, `hostssl all             pgforge_move 10.99.0.12/32`} {
		if !strings.Contains(string(cfg), want) {
			t.Errorf("no %s in %s", want, cfg)
		}
	}
	files, err := Server(c, c.With(spec.RoleDB)[0])
	if err != nil {
		t.Fatal(err)
	}
	if nft := string(find(files, "/app/pgforge-agent/config/nftables.nft").Content); !strings.Contains(nft, "tcp dport 5432 ip saddr @move_readers accept") {
		t.Errorf("%s", nft)
	}
	c.Network.MoveReaders = []string{"everyone"}
	if !spec.Blocked(c.Validate()) {
		t.Error("a name passed as an address")
	}
}
