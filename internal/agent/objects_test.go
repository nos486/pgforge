package agent

import (
	"strings"
	"testing"
)

func TestObjectSQL(t *testing.T) {
	b := func(v bool) *bool { return &v }
	n := func(v int) *int { return &v }
	ok := []struct {
		op      ObjectOp
		db, sql string
	}{
		{ObjectOp{Op: "create_role", Name: `a"b`, Login: b(true), ConnLimit: n(5)}, "postgres", `CREATE ROLE "a""b" WITH LOGIN CONNECTION LIMIT 5;`},
		{ObjectOp{Op: "grant_role", Name: "app", Role: "readers"}, "postgres", `GRANT "readers" TO "app";`},
		{ObjectOp{Op: "create_database", Name: "app", Owner: "app"}, "postgres", `CREATE DATABASE "app" OWNER "app";`},
		{ObjectOp{Op: "create_extension", Name: "postgis_topology", Database: "gis", Cascade: true}, "gis", `CREATE EXTENSION IF NOT EXISTS "postgis_topology" CASCADE;`},
		{ObjectOp{Op: "update_extension", Name: "vector", Database: "app", Version: "0.8.1"}, "app", `ALTER EXTENSION "vector" UPDATE TO '0.8.1';`},
		{ObjectOp{Op: "alter_database", Name: "app", ConnLimit: n(-1)}, "postgres", `ALTER DATABASE "app" CONNECTION LIMIT -1;`},
	}
	for _, c := range ok {
		db, q, err := ObjectSQL(c.op)
		if err != nil || db != c.db || q != c.sql {
			t.Errorf("%+v: %s %q %v", c.op, db, q, err)
		}
	}
	bad := []ObjectOp{
		{Op: "drop_role", Name: "postgres"},
		{Op: "create_role", Name: "replicator"},
		{Op: "create_role", Name: "pg_monitor"},
		{Op: "create_role", Name: "x", Password: "plain-text"},
		{Op: "drop_database", Name: "template1"},
		{Op: "create_database", Name: "x", Owner: "replicator"},
		{Op: "create_extension", Name: "x; drop table t", Database: "app"},
		{Op: "drop_extension", Name: "timescaledb", Database: "app"},
		{Op: "update_extension", Name: "vector", Database: "app", Version: "1'; --"},
		{Op: "grant_role", Name: "app", Role: "postgres"},
		{Op: "alter_role", Name: "app"},
		{Op: "truncate", Name: "app"},
	}
	for _, op := range bad {
		if _, q, err := ObjectSQL(op); err == nil {
			t.Errorf("%+v accepted: %s", op, q)
		}
	}
	_, q, err := ObjectSQL(ObjectOp{Op: "set_password", Name: "app", Password: "SCRAM-SHA-256$4096:c2FsdA==$c3RvcmVk:c2VydmVy"})
	if err != nil || !strings.HasPrefix(q, `ALTER ROLE "app" WITH PASSWORD 'SCRAM-SHA-256$4096:`) {
		t.Fatal(q, err)
	}
}
