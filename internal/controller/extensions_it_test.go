package controller

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/store"
)

// TestExtensionsWithRealImage downloads extensions from the real signed
// repositories, adds them to a real PostgreSQL image in registry:2 without
// Docker, and creates them in a server of the image Docker pulls. Opt-in:
//
//	PGFORGE_IT_EXT_IMAGE=pgforge/postgres:18-r2 go test ./internal/controller -run TestExtensionsWithRealImage -v -timeout 30m
//
// PGFORGE_IT_EXT_NAMES overrides the extensions (comma separated).
func TestExtensionsWithRealImage(t *testing.T) {
	src := os.Getenv("PGFORGE_IT_EXT_IMAGE")
	if src == "" {
		t.Skip("set PGFORGE_IT_EXT_IMAGE to a PostgreSQL image of images/postgres")
	}
	names := os.Getenv("PGFORGE_IT_EXT_NAMES")
	if names == "" {
		names = "http,pg_hint_plan,pg_squeeze,plpython3u,ip4r,timescaledb_toolkit"
	}
	ctx := context.Background()
	docker := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	dir := t.TempDir()
	arch := filepath.Join(dir, "pg.tar")
	docker("save", "-o", arch, src)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	name := fmt.Sprintf("pgforge-it-ext-%d", port)
	docker("run", "-d", "--rm", "--name", name, "-p", fmt.Sprintf("127.0.0.1:%d:5000", port), "registry:2")
	defer func() { _ = exec.Command("docker", "rm", "-f", name).Run() }()
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	for i := 0; ; i++ {
		if resp, err := http.Get(base + "/v2/"); err == nil {
			resp.Body.Close()
			break
		}
		if i > 100 {
			t.Fatal("the registry did not start")
		}
		time.Sleep(200 * time.Millisecond)
	}
	a, err := registry.OpenArchive(arch, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	reg := &registry.Client{Base: base}
	pushed, err := reg.Push(ctx, a, src, "pgforge/postgres", "it")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := &Server{Store: st, Log: slog.Default(), Bundles: &Bundles{Dir: t.TempDir(), Registry: reg}}
	im, err := reg.Open(ctx, pushed.Ref())
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	prof, err := s.profile(ctx, im)
	if err != nil {
		t.Fatal(err)
	}
	major := prof.PGMajor
	if major == 0 {
		major = 18
	}
	t.Logf("%s: PostgreSQL %d on %s, %d packages, %d extensions, keys of %d repositories (%s)", src, major, prof.Codename, len(prof.Packages), len(prof.Extensions), len(prof.Keys), time.Since(t0))
	ops := &agent.Ops{X: agent.OSExec{}}
	emit := func(e orchestrator.Event) { t.Logf("  %s %s %s", e.Stage, e.Status, e.Detail) }
	added := im
	for _, ext := range strings.Split(names, ",") {
		t.Run(ext, func(t *testing.T) {
			t0 := time.Now()
			ps, err := s.packageSource(ctx, prof, major)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range ps.problems {
				t.Error(p)
			}
			target := ps.find(ext)
			if target == "" {
				t.Fatal("no package")
			}
			l, err := extpkg.Resolve([]string{target}, prof.With(added.Packages).Packages, ps.index(ctx))
			if err != nil {
				t.Fatal(err)
			}
			pkgs, err := ps.materialize(ctx, l, []string{target}, emit)
			if err != nil {
				t.Fatal(err)
			}
			next, err := added.Compose(append(append([]extpkg.Package{}, added.Packages...), pkgs...))
			if err == nil {
				err = reg.PutComposed(ctx, next)
			}
			if err != nil {
				t.Fatal(err)
			}
			ref := fmt.Sprintf("localhost:%d/%s", port, next.Ref())
			docker("pull", "-q", ref)
			t.Cleanup(func() { _ = exec.Command("docker", "rmi", "-f", ref).Run() })
			req := agent.ExtensionTrialRequest{Image: ref, PGBin: fmt.Sprintf("/usr/lib/postgresql/%d/bin", major), Extensions: []string{ext}, Params: map[string]string{}}
			if lib := extpkg.PreloadOf(ext); lib != "" {
				req.Params[preloadParam] = lib
			}
			res, err := ops.ExtensionTrial(ctx, req)
			if err == nil && res.NeedsPreload && len(req.Params) == 0 && len(pkgs[len(pkgs)-1].Libraries) == 1 {
				req.Params[preloadParam] = pkgs[len(pkgs)-1].Libraries[0]
				res, err = ops.ExtensionTrial(ctx, req)
			}
			if err != nil || !res.OK {
				t.Fatalf("%v %+v", err, res)
			}
			t.Logf("%s %s works, preload %q (%s)", ext, res.Versions[ext], req.Params[preloadParam], time.Since(t0))
			if added, err = reg.Open(ctx, next.Ref()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
