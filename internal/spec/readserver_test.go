package spec

import (
	"strings"
	"testing"
)

func TestValidateReadServers(t *testing.T) {
	for name, x := range map[string]struct {
		edit func(c *Cluster, db []*Server)
		want string // "" for no blocker
	}{
		"good":        {func(c *Cluster, db []*Server) { db[2].ReadServer = &ReadServer{Databases: []string{"sales"}} }, ""},
		"no database": {func(c *Cluster, db []*Server) { db[2].ReadServer = &ReadServer{} }, "at least one database"},
		"port in use": {func(c *Cluster, db []*Server) { db[2].ReadServer = &ReadServer{Port: 5433, Databases: []string{"a"}} }, "read-only port"},
		"own user": {func(c *Cluster, db []*Server) {
			db[2].ReadServer = &ReadServer{Databases: []string{"a"}, Users: []string{"pgbouncer_auth"}}
		}, "cannot be limited"},
		"rule word": {func(c *Cluster, db []*Server) { db[2].ReadServer = &ReadServer{Databases: []string{"all"}} }, "cannot be opened"},
		"quote":     {func(c *Cluster, db []*Server) { db[2].ReadServer = &ReadServer{Databases: []string{`a" all`}} }, "cannot be opened"},
		"too few to fail over": {func(c *Cluster, db []*Server) {
			db[1].ReadServer = &ReadServer{Databases: []string{"a"}}
			db[2].ReadServer = &ReadServer{Databases: []string{"a"}}
		}, "at least two database servers"},
	} {
		c, err := Load("../../examples/standard.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var db []*Server
		for i := range c.Servers {
			if c.Servers[i].Has(RoleDB) {
				db = append(db, &c.Servers[i])
			}
		}
		x.edit(c, db)
		c.ApplyDefaults()
		var got []string
		for _, f := range c.Validate() {
			if f.Severity == Blocker {
				got = append(got, f.Message)
			}
		}
		if all := strings.Join(got, "\n"); (x.want == "") != (all == "") || !strings.Contains(all, x.want) {
			t.Errorf("%s: %q", name, all)
		}
	}
}
