package main

import (
	"encoding/json"
	"encoding/pem"
	"flag"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/store"
)

// Every documented route has a CLI command; this is the list of gaps the
// panel had over the CLI, kept closed.
func TestCLICoversEveryRoute(t *testing.T) {
	cov := cliCoverage()
	for _, r := range controller.APIRoutes() {
		if _, ok := cov[r]; !ok {
			t.Errorf("route %s has no CLI command: add it to restCmds (rest.go)", r)
		}
	}
	documented := map[string]bool{}
	for _, r := range controller.APIRoutes() {
		documented[r] = true
	}
	for r := range handRoutes {
		if !documented[r] {
			t.Errorf("handRoutes lists %s, which is not a route", r)
		}
	}
	// Two-word subcommands of hand-written commands must not be shadowed.
	hand := []string{"config plan", "config set", "config rollback", "template list", "template save", "template export",
		"template import", "template delete", "catalog gen", "catalog build", "node list", "node add", "node remove",
		"node replace", "etcd set", "gitops plan", "gitops apply", "compat check", "ca init", "ca issue",
		"bundle upload", "bundle list", "extension list", "extension add", "extension remove", "extension search", "extension upload", "extension fetch", "update plan", "update run", "update status", "update extensions", "upgrade plan", "upgrade rehearse",
		"upgrade run", "upgrade finalize", "upgrade rollback", "controller status", "controller standby", "controller promote", "controller demote", "controller activate"}
	uses := map[string]bool{}
	for _, rc := range restCmds {
		if uses[rc.Use] {
			t.Errorf("command %q is defined twice", rc.Use)
		}
		uses[rc.Use] = true
		if _, ok := controller.Route(rc.Route); !ok {
			t.Errorf("%s: route %s is not documented", rc.Use, rc.Route)
		}
	}
	for _, h := range hand {
		if uses[h] {
			t.Errorf("generic command %q shadows a hand-written one", h)
		}
	}
}

func TestJSONBody(t *testing.T) {
	b, err := jsonBody("", []string{"name=x", "cascade:=true", "ids:=[1,2]"})
	if err != nil || string(b) != `{"cascade":true,"ids":[1,2],"name":"x"}` {
		t.Fatalf("%s %v", b, err)
	}
	if b, _ := jsonBody(`{"a":1}`, nil); string(b) != `{"a":1}` {
		t.Errorf("%s", b)
	}
	if b, _ := jsonBody(`{"a":1}`, []string{"b=2"}); string(b) != `{"a":1,"b":"2"}` {
		t.Errorf("%s", b)
	}
	if b, _ := jsonBody("", nil); b != nil {
		t.Errorf("no body: %s", b)
	}
	if _, err := jsonBody("", []string{"oops"}); err == nil {
		t.Error("an argument without = is refused")
	}
}

// The generic commands and gitops plan/apply against a real controller.
func TestCLIAgainstController(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv := &controller.Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewTLSServer(srv.Handler())
	defer ts.Close()
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw}), 0o644)
	conn := []string{"-server", ts.URL, "-token", "t0ken", "-cacert", caFile}
	run := func(args ...string) error {
		t.Helper()
		rc, rest := findRest(args)
		if rc == nil {
			t.Fatalf("no command for %v", args)
		}
		return rc.run(append(rest, conn...))
	}
	readJSON := func(p string, v any) {
		t.Helper()
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, v); err != nil {
			t.Fatalf("%s: %v", b, err)
		}
	}

	// cluster put fills If-Match with the current version (0 for a new cluster).
	if err := run("cluster", "put", "-cluster", "main", "-f", "../../examples/standard.yaml"); err == nil || !strings.Contains(err.Error(), "-reason") {
		t.Fatalf("a reason is required: %v", err)
	}
	out := filepath.Join(dir, "out.json")
	if err := run("cluster", "put", "-cluster", "main", "-f", "../../examples/standard.yaml", "-reason", "init", "-o", out); err != nil {
		t.Fatal(err)
	}
	var put struct{ Version int }
	readJSON(out, &put)
	if put.Version != 1 {
		t.Fatalf("version %d", put.Version)
	}
	if err := run("cluster", "list", "-o", out); err != nil {
		t.Fatal(err)
	}
	var list []store.ClusterRow
	readJSON(out, &list)
	if len(list) != 1 || list[0].Name != "main" {
		t.Fatalf("%+v", list)
	}
	// Path flags are required; query flags pass through.
	if err := run("cluster", "history"); err == nil || !strings.Contains(err.Error(), "-cluster") {
		t.Errorf("missing -cluster: %v", err)
	}
	if err := run("cluster", "diff", "-cluster", "main", "-from", "0", "-to", "1", "-o", out); err != nil {
		t.Fatal(err)
	}
	// A JSON body from key=value arguments.
	if err := run("hba", "simulate", "-cluster", "main", "connection:={\"database\":\"app\",\"user\":\"app\",\"address\":\"10.10.0.5\",\"ssl\":true}", "-o", out); err != nil {
		t.Fatal(err)
	}
	if err := run("me", "-o", out); err != nil {
		t.Fatal(err)
	}

	// GitOps: a checkout with one changed and one new cluster.
	repo := t.TempDir()
	spec, _ := os.ReadFile("../../examples/standard.yaml")
	changed := strings.Replace(string(spec), "cron.timezone: Asia/Tehran", "cron.timezone: UTC", 1)
	os.MkdirAll(filepath.Join(repo, "main"), 0o755)
	os.WriteFile(filepath.Join(repo, "main", "cluster.yaml"), []byte(changed), 0o644)
	other := strings.NewReplacer("name: main", "name: second", "10.10.0.1", "10.20.0.1", "10.10.0.2", "10.20.0.2", "10.10.0.6", "10.20.0.6", "10.50.0.100", "10.50.0.101").Replace(string(spec))
	os.WriteFile(filepath.Join(repo, "second.cluster.yaml"), []byte(other), 0o644)
	md := filepath.Join(dir, "plan.md")
	if err := cmdGitOps(append([]string{"plan", "-dir", repo, "-format", "markdown", "-o", md, "-source", "mr !3"}, conn...)); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(md)
	for _, want := range []string{"PGForge plan for mr !3", "| main | `main/cluster.yaml` | :pencil2: changed | 1 |", "| second |", "`cron.timezone`"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("plan lacks %q:\n%s", want, b)
		}
	}
	if err := cmdGitOps(append([]string{"apply", "-dir", repo}, conn...)); err == nil {
		t.Error("apply needs a reason")
	}
	if err := cmdGitOps(append([]string{"apply", "-dir", repo, "-reason", "MR 3", "-store-only", "-cluster", "main"}, conn...)); err != nil {
		t.Fatal(err)
	}
	if row, _ := st.GetCluster(t.Context(), "main"); row.Version != 2 {
		t.Errorf("main version %d", row.Version)
	}
	if _, err := st.GetCluster(t.Context(), "second"); err == nil {
		t.Error("-cluster main stored second too")
	}
	h, _ := st.History(t.Context(), "main")
	if len(h) == 0 || !strings.Contains(h[0].Reason, "gitops: MR 3") {
		t.Errorf("history: %+v", h)
	}
	// A stale plan is refused by If-Match: the apply re-plans, so a panel
	// edit in between is planned against the new base.
	if err := cmdGitOps(append([]string{"apply", "-dir", repo, "-reason", "MR 3", "-store-only"}, conn...)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetCluster(t.Context(), "second"); err != nil {
		t.Error("second was not stored")
	}

	// The offline OpenAPI document matches what the controller serves.
	local, remote := filepath.Join(dir, "local.json"), filepath.Join(dir, "remote.json")
	if err := cmdOpenAPI([]string{"-o", local}); err != nil {
		t.Fatal(err)
	}
	if err := cmdOpenAPI(append([]string{"-remote", "-o", remote}, conn...)); err != nil {
		t.Fatal(err)
	}
	var a, r map[string]any
	readJSON(local, &a)
	readJSON(remote, &r)
	if len(a["paths"].(map[string]any)) != len(r["paths"].(map[string]any)) {
		t.Error("local and served documents differ")
	}
}

// A path or query parameter must not take the name of a common flag such as
// -server: the flag package panics.
func TestRestFlagNames(t *testing.T) {
	common := flag.NewFlagSet("", flag.ContinueOnError)
	newAPIFlags(common)
	for _, n := range []string{"reason", "if-match", "dry-run", "f", "d", "o", "no-follow"} {
		common.String(n, "", "")
	}
	for _, rc := range restCmds {
		for _, m := range pathVar.FindAllStringSubmatch(rc.Route, -1) {
			n := m[1]
			if f, ok := pathFlag[n]; ok {
				n = f
			}
			if common.Lookup(n) != nil {
				t.Errorf("%s: path parameter %s uses the common flag -%s", rc.Use, m[1], n)
			}
		}
	}
}
