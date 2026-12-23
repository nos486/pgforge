package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/extpkg/exttest"
	"github.com/nos486/pgforge/internal/spec"
)

// timescaleImage is a PostgreSQL image with one TimescaleDB version.
func timescaleImage(e *extServer, ts, glibc, icu string) map[string]string {
	f := exttest.ImageFiles(18, e.repo.Key, map[string]string{"postgresql-18": "18.9-1.pgdg13+1", "libc6": glibc, "libicu76": icu})
	f["usr/share/postgresql/18/extension/timescaledb.control"] = "default_version = '" + ts + "'\n"
	for _, l := range []string{"timescaledb-", "timescaledb-tsl-"} {
		f["usr/lib/postgresql/18/lib/"+l+ts+".so"] = l + ts
	}
	return f
}

func (e *extServer) plan(t *testing.T, query string) (blocked bool, checks string) {
	t.Helper()
	_, out := req(t, "GET", e.URL+"/api/v1/clusters/main/update?"+query, nil, nil)
	return out["blocked"] == true, fmt.Sprint(out["checks"])
}

func (e *extServer) databases(l ...agent.PGDatabase) {
	e.db.mu.Lock()
	defer e.db.mu.Unlock()
	e.db.obj.Databases = l
}

func timescaleDB(name, version, ships string) agent.PGDatabase {
	return agent.PGDatabase{Name: name, Extensions: []agent.PGExtension{{Name: "timescaledb", Version: version, DefaultVersion: ships}}}
}

// Databases keep the library of their TimescaleDB version through image updates
// and rollbacks, until none needs it.
func TestUpdateKeepsTimescaleLibraries(t *testing.T) {
	e := extensionServer(t)
	kept := func() []string {
		t.Helper()
		im, err := e.reg.Open(context.Background(), e.spec(t).Images.Postgres)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, p := range im.Packages {
			out = append(out, p.Libraries...)
		}
		return out
	}
	version := func() int {
		row, err := e.st.GetCluster(context.Background(), "main")
		if err != nil {
			t.Fatal(err)
		}
		return row.Version
	}

	e.databases(agent.PGDatabase{Name: "app"})
	e.ok(t, "clusters/main/update", `{"bundle":"`+e.releaseOf(t, "18.9", timescaleImage(e, "2.24.0", "2.41-12", "76.1-4"))+`"}`)
	if l := kept(); len(l) != 0 {
		t.Fatalf("kept for nobody: %v", l)
	}
	old := version()

	e.databases(timescaleDB("app", "2.24.0", "2.24.0"), timescaleDB("logs", "2.24.0", "2.24.0"))
	next := e.releaseOf(t, "18.10", timescaleImage(e, "2.25.1", "2.41-13", "76.1-5"))
	blocked, checks := e.plan(t, "bundle="+next)
	if blocked || !strings.Contains(checks, "app, logs still use TimescaleDB 2.24.0: its library stays") || !strings.Contains(checks, "glibc 2.41 and ICU 76.1 in both images") {
		t.Fatalf("%v %s", blocked, checks)
	}
	e.ok(t, "clusters/main/update", `{"bundle":"`+next+`"}`)
	if l := kept(); !slices.Equal(l, []string{"timescaledb-2.24.0", "timescaledb-tsl-2.24.0"}) {
		t.Fatalf("libraries %v", l)
	}
	for _, sv := range e.spec(t).With(spec.RoleDB) {
		if r := e.w.running[sv.Name+"/postgres"]; len(r) != 1 || !strings.Contains(r[0], "-ext-") {
			t.Errorf("%s runs %v", sv.Name, r)
		}
	}

	// app was updated since. On the way back it keeps the new version, and that
	// is no update of the extension.
	e.databases(timescaleDB("app", "2.25.1", "2.24.0"), timescaleDB("logs", "2.24.0", "2.24.0"))
	blocked, checks = e.plan(t, fmt.Sprintf("to_version=%d", old))
	if blocked || !strings.Contains(checks, "app still uses TimescaleDB 2.25.1, which is newer than the 2.24.0") {
		t.Fatalf("%v %s", blocked, checks)
	}
	e.ok(t, "clusters/main/update", fmt.Sprintf(`{"to_version":%d}`, old))
	if l := kept(); !slices.Equal(l, []string{"timescaledb-2.25.1", "timescaledb-tsl-2.25.1"}) {
		t.Fatalf("libraries after the way back: %v", l)
	}
	if _, out := req(t, "GET", e.URL+"/api/v1/clusters/main/update/extensions", nil, nil); len(out["pending"].([]any)) != 0 {
		t.Fatalf("a downgrade is offered: %v", out["pending"])
	}

	// The kept library moves on, and goes once nobody needs it.
	e.databases(timescaleDB("app", "2.25.1", "2.24.0"), timescaleDB("logs", "2.26.0", "2.24.0"))
	e.ok(t, "clusters/main/update", `{"bundle":"`+e.releaseOf(t, "18.11", timescaleImage(e, "2.26.0", "2.41-13", "76.1-5"))+`"}`)
	if l := kept(); !slices.Equal(l, []string{"timescaledb-2.25.1", "timescaledb-tsl-2.25.1"}) {
		t.Fatalf("libraries of an image before: %v", l)
	}
	e.databases(timescaleDB("app", "2.26.0", "2.26.0"))
	e.ok(t, "clusters/main/update", `{"bundle":"`+e.releaseOf(t, "18.12", timescaleImage(e, "2.26.1", "2.41-13", "76.1-5"))+`"}`)
	if l := kept(); !slices.Equal(l, []string{"timescaledb-2.26.0", "timescaledb-tsl-2.26.0"}) {
		t.Fatalf("libraries nobody needs: %v", l)
	}
	if blocked, checks := e.plan(t, "bundle="+e.release(t)); !blocked || !strings.Contains(checks, "has no TimescaleDB") {
		t.Fatalf("an image without TimescaleDB: %v %s", blocked, checks)
	}
}

func TestUpdateComparesCollationLibraries(t *testing.T) {
	e := extensionServer(t)
	e.databases(agent.PGDatabase{Name: "app"})
	e.ok(t, "clusters/main/update", `{"ack_collation":true,"bundle":"`+e.releaseOf(t, "18.9", timescaleImage(e, "2.24.0", "2.41-12", "76.1-4"))+`"}`)
	id := e.releaseOf(t, "18.10", timescaleImage(e, "2.24.0", "2.42-1", "77.1-1"))
	if blocked, checks := e.plan(t, "bundle="+id); !blocked || !strings.Contains(checks, "glibc 2.41 to 2.42, ICU 76.1 to 77.1") || !strings.Contains(checks, "REINDEX") {
		t.Fatalf("%v %s", blocked, checks)
	}
	if blocked, checks := e.plan(t, "ack_collation=1&bundle="+id); blocked {
		t.Fatal(checks)
	}
	e.databases(agent.PGDatabase{Name: "app", Collations: []string{"database default (2.41 to 2.42)"}})
	j := e.job(t, "clusters/main/update", `{"ack_collation":true,"bundle":"`+id+`"}`)
	if j["error"] != nil || !strings.Contains(fmt.Sprint(j["events"]), "app has text indexes in the sort order") {
		t.Fatalf("%v\n%v", j["error"], j["events"])
	}
	if _, out := req(t, "GET", e.URL+"/api/v1/clusters/main/update/extensions", nil, nil); len(out["collations"].([]any)) != 1 {
		t.Fatalf("%v", out)
	}
}

// Going back to an image without a database's locale is refused.
func TestUpdateChecksLocales(t *testing.T) {
	e := extensionServer(t)
	old := e.base
	db := func(l ...string) { e.databases(agent.PGDatabase{Name: "app", Locales: l}) }
	files := timescaleImage(e, "2.24.0", "2.41-12", "76.1-4")
	files["usr/share/pgforge/locales"] = "C\nC.utf8\nPOSIX\nde_DE.utf8\n"
	db("C.UTF-8")
	e.ok(t, "clusters/main/update", `{"bundle":"`+e.releaseOf(t, "18.9", files)+`"}`)
	db("de_DE.UTF-8", "C.UTF-8")
	if blocked, checks := e.plan(t, "ack_collation=1&to_version=1"); !blocked || !strings.Contains(checks, "app uses the locale de_DE.UTF-8, which") {
		t.Fatalf("back to %s: %v %s", old, blocked, checks)
	}
	db("C.UTF-8", "C")
	if blocked, checks := e.plan(t, "ack_collation=1&to_version=1"); blocked {
		t.Fatal(checks)
	}
	db() // an agent that does not say
	if _, checks := e.plan(t, "ack_collation=1&to_version=1"); !strings.Contains(checks, "lacks locales that the running one has") {
		t.Fatal(checks)
	}
}

// The agents are a version of their own, and nothing else is stored before
// every server has its images.
func TestUpdateStoresAfterThePull(t *testing.T) {
	e := extensionServer(t)
	e.databases(agent.PGDatabase{Name: "app"})
	before := e.spec(t).Images
	id := e.releaseOf(t, "18.9", timescaleImage(e, "2.24.0", "2.41-12", "76.1-4"), bundle.Image{Ref: "pgforge/pgforge-agent:9.9", File: "images/agent.tar"})
	pgPull := func(fail bool) {
		e.w.mu.Lock()
		defer e.w.mu.Unlock()
		e.w.noPull = ""
		if fail {
			e.w.noPull = "pgforge/postgres:18.9"
		}
	}
	run := `{"ack_collation":true,"bundle":"` + id + `"}`
	pgPull(true)
	j := e.job(t, "clusters/main/update", run)
	if err := fmt.Sprint(j["error"]); !strings.Contains(err, "only the agents were updated") || !strings.Contains(err, "no route to registry") {
		t.Fatalf("%v", j["error"])
	}
	now := e.spec(t).Images
	if now.Postgres != before.Postgres || !strings.Contains(now.Agent, "pgforge-agent:9.9") || e.count("up ") != 0 {
		t.Fatalf("%+v", now)
	}
	pgPull(false)
	e.ok(t, "clusters/main/update", run)
	if now = e.spec(t).Images; !strings.Contains(now.Postgres, "postgres:18.9") {
		t.Fatalf("%+v", now)
	}
}

func TestRegistryGate(t *testing.T) {
	old := gateWait
	gateWait = time.Millisecond
	defer func() { gateWait = old }()
	var g registryGate
	done, err := g.write(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.collect(); err == nil {
		t.Fatal("collected while an image was written")
	}
	done()
	done() // counts once
	end, err := g.collect()
	if err != nil || !g.collecting() {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := g.write(ctx); err == nil {
		t.Fatal("wrote during the collection")
	}
	go func() { time.Sleep(5 * time.Millisecond); end() }()
	if done, err = g.write(context.Background()); err != nil {
		t.Fatal(err)
	}
	done()
}
