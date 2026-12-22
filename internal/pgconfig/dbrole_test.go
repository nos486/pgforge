package pgconfig

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func withDBRole(t *testing.T, l ...spec.DBRoleSetting) *spec.Cluster {
	c := load(t)
	c.DBRoleSettings = l
	return c
}

func TestDiffDBRole(t *testing.T) {
	cat := testCatalog(t)
	old := withDBRole(t, spec.DBRoleSetting{Role: "app", Parameters: map[string]string{"work_mem": "32MB"}})
	cur := withDBRole(t,
		spec.DBRoleSetting{Role: "app", Parameters: map[string]string{"work_mem": "32768kB"}}, // same value
		spec.DBRoleSetting{Database: "reports", Role: "analyst", Parameters: map[string]string{"work_mem": "256MB"}})
	p := Diff(old, cur, cat)
	if len(p.DBRole) != 1 || p.DBRole[0].Role != "analyst" || p.DBRole[0].Database != "reports" || p.DBRole[0].After != "256MB" {
		t.Fatalf("db/role changes: %+v", p.DBRole)
	}
	if p.Restart || p.Patch != nil || len(p.Changes) != 1 || p.Changes[0].Scope != "role:analyst@db:reports" || p.Changes[0].Apply != "new-session" {
		t.Fatalf("plan: %+v", p)
	}

	bad := withDBRole(t, spec.DBRoleSetting{Database: "x", Parameters: map[string]string{"shared_buffers": "1GB"}})
	if p := Diff(old, bad, cat); !p.Blocked() || !strings.Contains(strings.Join(p.Problems, ";"), "cannot be set per database or role") {
		t.Fatalf("postmaster parameter per database accepted: %+v", p.Problems)
	}
	if p := Diff(old, withDBRole(t), cat); len(p.DBRole) != 1 || p.DBRole[0].After != "" {
		t.Fatalf("removal: %+v", p.DBRole)
	}
}

func TestApplyDBRoleOnPrimaryAndRevert(t *testing.T) {
	cur := withDBRole(t, spec.DBRoleSetting{Role: "app", Parameters: map[string]string{"work_mem": "64MB"}})
	e, s, log := executor(t, load(t), cur)
	if err := e.Apply(context.Background()); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if s.dbrole["/app"]["work_mem"] != "64MB" {
		t.Fatalf("pg_db_role_setting: %v", s.dbrole)
	}
	// What the agent sets on the database browser's roles is not drift.
	s.dbrole["/pgforge_browse_read"] = map[string]string{"temp_file_limit": "2GB"}
	if live, err := e.LiveDBRole(context.Background()); err != nil || len(live) != 1 {
		t.Fatalf("live settings: %v %v", live, err)
	}

	// A rejected value changes nothing else.
	e2, s2, _ := executor(t, load(t), with(t, "work_mem", "99MB"))
	e2.Cluster.DBRoleSettings = cur.DBRoleSettings
	e2.Plan = Diff(e2.Previous, e2.Cluster, e2.Catalog)
	s2.dbroleErr = errors.New(`role "app" does not exist`)
	if err := e2.Apply(context.Background()); err == nil || s2.patches != 0 {
		t.Fatalf("err %v, patches %d", err, s2.patches)
	}

	// A failed canary reverts the database/role settings too.
	e3, s3, _ := executor(t, load(t), with(t, "work_mem", "64MB"))
	e3.Cluster.DBRoleSettings = cur.DBRoleSettings
	e3.Plan = Diff(e3.Previous, e3.Cluster, e3.Catalog)
	if err := e3.Apply(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := e3.Revert(context.Background(), "canary"); !errors.Is(err, ErrReverted) {
		t.Fatal(err)
	}
	if len(s3.dbrole) != 0 {
		t.Fatalf("not reverted: %v", s3.dbrole)
	}
}

func TestDBRoleDiffNormalizes(t *testing.T) {
	cat := testCatalog(t)
	desired := []spec.DBRoleSetting{{Database: "d", Role: "r", Parameters: map[string]string{"search_path": `"$user", public`, "work_mem": "64MB"}}}
	live := map[string]string{
		dbRoleKey("d", "r", "search_path"): `"$user", public`,
		dbRoleKey("d", "r", "work_mem"):    "65536kB",
		dbRoleKey("", "x", "work_mem"):     "1GB", // set outside the panel
	}
	d := DBRoleDiff(desired, live, cat)
	if len(d) != 1 || d[0].Role != "x" || d[0].After != "" || d[0].Before != "1GB" {
		t.Fatalf("%+v", d)
	}
}

func TestDriftDetectAndRevert(t *testing.T) {
	c := withDBRole(t, spec.DBRoleSetting{Role: "app", Parameters: map[string]string{"work_mem": "64MB"}})
	e, s, log := executor(t, c, c)
	files, err := render.Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	s.hashes = map[string]string{}
	for node, fl := range files {
		for _, f := range fl {
			b, _ := render.ResolveSecrets(f.Content, e.Secrets)
			s.hashes[node+f.Path] = render.Hash(b)
		}
	}
	s.hashes["pg-node2/app/postgres/config/patroni.yml"] = "edited"
	s.autoConf = map[string]map[string]string{"pg-node3": {"work_mem": "2GB"}}
	// Outside the panel: patronictl edit-config, ALTER ROLE ... SET.
	s.dcs["work_mem"] = "1GB"
	s.dcs["custom.extra"] = "on"
	s.settings["ttl"] = 99
	s.dbrole = map[string]map[string]string{"/app": {"work_mem": "8MB"}, "reports/": {"statement_timeout": "0"}}
	r := e.Drift(context.Background())
	kinds := map[string][]string{}
	for _, it := range r.Items {
		kinds[it.Kind] = append(kinds[it.Kind], it.Key)
	}
	if len(kinds[DriftDCS]) != 2 || len(kinds[DriftDCSSetting]) != 1 || len(kinds[DriftDBRole]) != 2 || len(kinds[DriftFile]) != 1 || len(kinds[DriftAutoConf]) != 1 {
		t.Fatalf("items %+v errors %v", r.Items, r.Errors)
	}
	if len(r.Errors) != 0 {
		t.Fatalf("errors: %v", r.Errors)
	}
	if err := e.RevertDrift(context.Background(), r.Items); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if _, ok := s.dcs["custom.extra"]; ok || s.dcs["work_mem"] == "1GB" {
		t.Fatalf("dcs not restored: %v", s.dcs)
	}
	if s.dbrole["/app"]["work_mem"] != "64MB" || s.dbrole["reports/"] != nil {
		t.Fatalf("db/role not restored: %v", s.dbrole)
	}
	if r := e.Drift(context.Background()); len(r.Items) != 0 {
		t.Fatalf("still drifted: %+v", r.Items)
	}
}

func TestSandboxParamsAndGroups(t *testing.T) {
	c := load(t)
	p, err := SandboxParams(c, c.With(spec.RoleDB)[0])
	if err != nil {
		t.Fatal(err)
	}
	if p["ssl"] != "off" || p["archive_mode"] != "off" || p["shared_buffers"] != "32MB" {
		t.Fatalf("%v", p)
	}
	for _, k := range []string{"ssl_cert_file", "archive_command", "log_directory"} {
		if _, ok := p[k]; ok {
			t.Errorf("%s kept", k)
		}
	}
	cur := load(t)
	cur.Servers[0].Overrides = map[string]string{"work_mem": "8MB"}
	e, _, _ := executor(t, c, cur)
	runs, err := e.Sandbox(context.Background(), true)
	if err != nil || len(runs) != 2 || !SandboxOK(runs) {
		t.Fatalf("%v %+v", err, runs)
	}
}
