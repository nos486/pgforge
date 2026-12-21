package pgobjects

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

func TestDiff(t *testing.T) {
	c := &spec.Cluster{
		Users: []spec.User{
			{Name: "readers", NoLogin: true},
			{Name: "app", ConnectionLimit: 50, MemberOf: []string{"readers"}},
			{Name: "etl", CreateDB: true},
		},
		Databases: []spec.Database{
			{Name: "app", Owner: "app", Extensions: []string{"postgis", "vector"}},
			{Name: "metrics", Extensions: []string{"timescaledb"}},
		},
	}
	live := &agent.PGObjects{
		Roles: []agent.PGRole{
			{Name: "postgres", Superuser: true, Login: true, ConnLimit: -1},
			{Name: "readers", ConnLimit: -1},
			{Name: "etl", Login: true, ConnLimit: -1, MemberOf: []string{"readers"}},
			{Name: "legacy", Login: true, ConnLimit: -1},
		},
		Databases: []agent.PGDatabase{
			{Name: "postgres", Owner: "postgres", ConnLimit: -1},
			{Name: "metrics", Owner: "etl", ConnLimit: -1, Extensions: []agent.PGExtension{
				{Name: "plpgsql", Version: "1.0", DefaultVersion: "1.0"},
				{Name: "timescaledb", Version: "2.31.0", DefaultVersion: "2.32.3"},
				{Name: "pg_trgm", Version: "1.6", DefaultVersion: "1.6"},
			}},
			{Name: "old", Owner: "legacy", ConnLimit: -1},
		},
	}
	calls := 0
	p, err := Diff(c, live, func(u string) (string, error) { calls++; return "SCRAM-SHA-256$4096:a$b:c", nil })
	if err != nil {
		t.Fatal(err)
	}
	var ops []string
	for _, o := range p.Ops {
		s := o.Op + " " + o.Name
		if o.Role != "" {
			s += " " + o.Role
		}
		if o.Database != "" {
			s += "@" + o.Database
		}
		ops = append(ops, s)
	}
	want := "create_role app|alter_role etl|grant_role app readers|revoke_role etl readers|create_database app|alter_database metrics|create_extension postgis@app|create_extension vector@app"
	if strings.Join(ops, "|") != want {
		t.Fatalf("ops:\n%s\nwant\n%s", strings.Join(ops, "|"), want)
	}
	if calls != 1 || p.Ops[0].Password == "" || *p.Ops[0].ConnLimit != 50 {
		t.Fatalf("create app: %+v calls=%d", p.Ops[0], calls)
	}
	st := map[string]string{}
	for _, it := range p.Items {
		st[it.Kind+":"+it.Database+":"+it.Name] = it.Status
	}
	for k, v := range map[string]string{
		"user::readers": "ok", "user::app": "missing", "user::etl": "differs", "user::legacy": "unmanaged",
		"database::app": "missing", "database::metrics": "differs", "database::old": "unmanaged",
		"extension:metrics:timescaledb": "update", "extension:metrics:pg_trgm": "unmanaged", "extension:app:postgis": "missing",
	} {
		if st[k] != v {
			t.Errorf("%s = %q, want %q", k, st[k], v)
		}
	}
	if _, ok := st["user::postgres"]; ok {
		t.Error("reserved roles must not be listed")
	}
	// Reporting without a verifier: nothing is generated.
	p, _ = Diff(c, live, nil)
	if p.Ops[0].Password != "" {
		t.Fatal("no verifier expected")
	}
}
