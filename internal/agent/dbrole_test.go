package agent

import (
	"context"
	"strings"
	"testing"
)

func TestDBRoleSQL(t *testing.T) {
	q, err := DBRoleSQL(DBRoleRequest{Changes: []DBRoleChange{
		{Database: `we"ird`, Name: "work_mem", Value: "64MB"},
		{Role: "app", Database: "db", Name: "search_path", Value: `"$user", public`},
		{Role: "app", Name: "application_name", Value: "it's"},
		{Role: "app", Name: "statement_timeout", Reset: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"IF pg_is_in_recovery() THEN RAISE EXCEPTION",
		`ALTER DATABASE "we""ird" SET work_mem = '64MB';`,
		`ALTER ROLE "app" IN DATABASE "db" SET search_path = '$user', 'public';`,
		`ALTER ROLE "app" SET application_name = 'it''s';`,
		`ALTER ROLE "app" RESET statement_timeout;`,
	} {
		if !strings.Contains(q, want) {
			t.Errorf("missing %q in\n%s", want, q)
		}
	}
	for _, bad := range []DBRoleChange{
		{Role: "app", Name: "work_mem; DROP TABLE x", Value: "1"},
		{Name: "work_mem", Value: "1"},
		{Role: "a\nb", Name: "work_mem", Value: "1"},
		{Role: strings.Repeat("r", 64), Name: "work_mem", Value: "1"},
	} {
		if _, err := DBRoleSQL(DBRoleRequest{Changes: []DBRoleChange{bad}}); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestDBRoleSettingsAndReset(t *testing.T) {
	x := &fakeExec{out: map[string]string{"docker exec -u postgres postgres psql": `[{"database":"","role":"app","settings":["work_mem=64MB"]}]`}}
	o := &Ops{X: x}
	rows, err := o.DBRoleSettings(context.Background())
	if err != nil || len(rows) != 1 || rows[0].Role != "app" || rows[0].Settings[0] != "work_mem=64MB" {
		t.Fatalf("%v %+v", err, rows)
	}
	if err := o.ResetAutoConf(context.Background()); err != nil {
		t.Fatal(err)
	}
	last := x.calls[len(x.calls)-1].cmd
	if !strings.HasPrefix(last, "docker exec -u postgres postgres sh -c set -eu") || !strings.Contains(last, "postgresql.auto.conf") {
		t.Fatalf("reset ran %q", last)
	}
}
