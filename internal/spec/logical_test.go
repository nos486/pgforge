package spec

import (
	"strings"
	"testing"
)

func TestLogicalValidation(t *testing.T) {
	c := &Cluster{Servers: []Server{{Name: "repo", Roles: []Role{RoleRepo}}, {Name: "db1", Roles: []Role{RoleDB}}, {Name: "lb", Roles: []Role{RoleLB}}}}
	ok := LogicalBackup{Name: "orders", Level: "table", Database: "shop", Tables: []string{"public.orders", "metrics.*"}, Store: "repo", Schedule: "0 3 * * *", Keep: 3}
	check := func(want Severity, msg string, change func(*LogicalBackup)) {
		t.Helper()
		b := ok
		change(&b)
		c.Backup.Logical = []LogicalBackup{b}
		fs := c.validateLogical()
		if want == "" {
			if len(fs) != 0 {
				t.Errorf("%v", fs)
			}
			return
		}
		if len(fs) != 1 || fs[0].Severity != want || !strings.Contains(fs[0].Message, msg) {
			t.Errorf("want %s %q, got %v", want, msg, fs)
		}
	}
	check("", "", func(*LogicalBackup) {})
	check("", "", func(b *LogicalBackup) { b.Schedule = "off" })
	check("", "", func(b *LogicalBackup) { b.Level, b.Tables = "database", nil })
	check(Warning, "lost together with", func(b *LogicalBackup) { b.Store = "db1" })
	check(Blocker, "repository host or a database server", func(b *LogicalBackup) { b.Store = "lb" })
	check(Blocker, "not a server", func(b *LogicalBackup) { b.Store = "x" })
	check(Blocker, "level", func(b *LogicalBackup) { b.Level = "server" })
	check(Blocker, "at least one table", func(b *LogicalBackup) { b.Tables = nil })
	check(Blocker, "schema.table", func(b *LogicalBackup) { b.Tables = []string{"orders"} })
	check(Blocker, "belong to level table", func(b *LogicalBackup) { b.Level = "database" })
	check(Blocker, "schedule", func(b *LogicalBackup) { b.Schedule = "daily" })
	check(Blocker, "keep", func(b *LogicalBackup) { b.Keep = 0 })
	check(Blocker, "invalid database", func(b *LogicalBackup) { b.Database = "template0" })
	c.Backup.Logical = []LogicalBackup{ok, ok}
	if fs := c.validateLogical(); len(fs) != 1 || !strings.Contains(fs[0].Message, "twice") {
		t.Errorf("%v", fs)
	}
}
