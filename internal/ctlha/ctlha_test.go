package ctlha_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/store"
)

type active struct {
	srv    *controller.Server
	ts     *httptest.Server
	dir    string
	pem    []byte
	fenced bool
}

func newActive(t *testing.T) *active { return newActiveIn(t, "") }

// newActiveIn seals the master key when there is a passphrase.
func newActiveIn(t *testing.T, passphrase string) *active {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err == nil && passphrase != "" {
		st.Close()
		if err := store.Seal(dir, passphrase); err != nil {
			t.Fatal(err)
		}
		st, err = store.OpenWithPassphrase(dir, passphrase)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	a := &active{dir: dir}
	ha, err := controller.NewControllerHA(dir, "", "")
	if err != nil {
		t.Fatal(err)
	}
	ha.OnFence = func() { a.fenced = true }
	a.srv = &controller.Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", HA: ha,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	a.ts = httptest.NewTLSServer(a.srv.Handler())
	t.Cleanup(a.ts.Close)
	a.pem = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.ts.Certificate().Raw})
	return a
}

func (a *active) call(t *testing.T, method, path, token string, body []byte, hdr map[string]string) (int, []byte) {
	t.Helper()
	r, _ := http.NewRequest(method, a.ts.URL+path, bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	resp, err := a.ts.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestStandbyPullAndPromote(t *testing.T) {
	ctx := context.Background()
	a := newActive(t)
	spec, _ := os.ReadFile("../../examples/standard.yaml")
	if code, b := a.call(t, "PUT", "/api/v1/clusters/main", "t0ken", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); code != 201 && code != 200 {
		t.Fatalf("put cluster: %d %s", code, b)
	}

	// The standby host makes its key pair, token and registration.
	sdir := t.TempDir()
	res, err := ctlha.Init(ctlha.InitOptions{DataDir: sdir, Name: "ctl2", Primary: a.ts.URL, CACert: a.pem})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Created || res.Registration.TokenSHA256 == "" {
		t.Fatalf("%+v", res)
	}
	if fi, err := os.Stat(filepath.Join(sdir, ctlha.KeyFile)); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("key file %v %v", fi, err)
	}
	if _, err := ctlha.Open(sdir, "test", nil); err != nil {
		t.Fatal(err)
	}
	tok, _ := os.ReadFile(filepath.Join(sdir, ctlha.TokenFile))
	token := strings.TrimSpace(string(tok))

	// Not registered yet: the token is refused.
	sb, _ := ctlha.Open(sdir, "test", nil)
	if _, err := sb.SyncOnce(ctx); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("unregistered pull: %v", err)
	}

	// Register on the active controller (no secret in the request or answer).
	reg, _ := os.ReadFile(filepath.Join(sdir, ctlha.RegistrationFile))
	if code, b := a.call(t, "POST", "/api/v1/controller/standbys", "t0ken", reg, nil); code != 400 {
		t.Fatalf("no reason: %d %s", code, b)
	}
	code, b := a.call(t, "POST", "/api/v1/controller/standbys", "t0ken", reg, map[string]string{"X-PGForge-Reason": "DR controller"})
	if code != 200 || strings.Contains(string(b), token) || strings.Contains(string(b), "token_sha256\":\"") {
		t.Fatalf("add: %d %s", code, b)
	}
	if code, _ := a.call(t, "POST", "/api/v1/controller/standbys", "t0ken", reg, map[string]string{"X-PGForge-Reason": "again"}); code != 409 {
		t.Fatalf("duplicate: %d", code)
	}

	// The replication token reaches nothing but replication.
	if code, _ := a.call(t, "GET", "/api/v1/clusters", token, nil, nil); code != 403 {
		t.Fatalf("standby token read clusters: %d", code)
	}
	if code, _ := a.call(t, "PUT", "/api/v1/clusters/main", token, spec, map[string]string{"If-Match": "1", "X-PGForge-Reason": "x"}); code != 403 {
		t.Fatalf("standby token wrote: %d", code)
	}
	other, _ := json.Marshal(ctlha.ReplicaRequest{Standby: "ctl3"})
	if code, _ := a.call(t, "POST", "/api/v1/controller/replica", token, other, nil); code != 403 {
		t.Fatalf("pull as another standby: %d", code)
	}

	st, err := sb.SyncOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Clusters) != 1 || st.Clusters[0].Name != "main" || st.PrimaryEpoch != 1 || st.PrimaryRole != "active" {
		t.Fatalf("state %+v", st)
	}
	for i := 0; i < 4; i++ {
		if _, err := sb.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if names, _ := ctlha.Archives(filepath.Join(sdir, ctlha.ReplicaDir)); len(names) != ctlha.DefaultKeep {
		t.Fatalf("kept %d archives", len(names))
	}
	// The archive is encrypted: the master key is not in it in clear.
	names, _ := ctlha.Archives(filepath.Join(sdir, ctlha.ReplicaDir))
	sealed, _ := os.ReadFile(filepath.Join(sdir, ctlha.ReplicaDir, names[0]))
	mk, _ := os.ReadFile(filepath.Join(a.dir, "master.key"))
	if bytes.Contains(sealed, mk) || bytes.Contains(sealed, []byte("SQLite format")) {
		t.Fatal("the replica archive holds clear text")
	}

	code, b = a.call(t, "GET", "/api/v1/controller/ha", "t0ken", nil, nil)
	if code != 200 || !strings.Contains(string(b), `"name":"ctl2"`) || !strings.Contains(string(b), `"stale":false`) || strings.Contains(string(b), st.Name+token) {
		t.Fatalf("ha: %d %s", code, b)
	}
	resp, _ := a.ts.Client().Get(a.ts.URL + "/metrics")
	mb, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(mb), `pgforge_controller_standby_last_sync_timestamp_seconds{standby="ctl2"}`) || !strings.Contains(string(mb), `pgforge_controller_role{role="active"} 1`) {
		t.Fatalf("metrics:\n%s", mb)
	}

	// Promotion needs the checklist and a reason.
	if _, err := sb.Promote(ctx, ctlha.PromoteOptions{Reason: "x"}); err == nil || !strings.Contains(err.Error(), "checklist") {
		t.Fatalf("no checklist: %v", err)
	}
	all := ctlha.Checklist{OldStopped: true, AddressMoved: true, LossAccepted: true}
	dry, err := sb.Promote(ctx, ctlha.PromoteOptions{Checklist: all, Reason: "drill", DryRun: true})
	if err != nil || dry.Epoch != 2 || a.fenced {
		t.Fatalf("dry run %+v %v (fenced %t)", dry, err, a.fenced)
	}
	if _, err := os.Stat(filepath.Join(sdir, "pgforge.db")); err == nil {
		t.Fatal("dry run restored")
	}

	// A change made just before the promotion survives it (demote, then final archive).
	if code, b := a.call(t, "PUT", "/api/v1/clusters/main", "t0ken", spec, map[string]string{"If-Match": "1", "X-PGForge-Reason": "late change"}); code != 200 && code != 201 {
		t.Fatalf("late change: %d %s", code, b)
	}
	pr, err := sb.Promote(ctx, ctlha.PromoteOptions{Checklist: all, Reason: "site A lost", Actor: "ops"})
	if err != nil {
		t.Fatal(err)
	}
	if !pr.Demoted || !pr.FinalSync || pr.Epoch != 2 || !strings.HasPrefix(pr.LossWindow, "none") {
		t.Fatalf("promote %+v", pr)
	}

	// The old controller is fenced: reads work, changes are refused, jobs stopped.
	if !a.fenced || a.srv.HA.Role().Role != ctlha.RoleFenced {
		t.Fatalf("old controller not fenced: %+v", a.srv.HA.Role())
	}
	if code, _ := a.call(t, "GET", "/api/v1/clusters/main", "t0ken", nil, nil); code != 200 {
		t.Fatalf("read on fenced: %d", code)
	}
	if code, b := a.call(t, "PUT", "/api/v1/clusters/main", "t0ken", spec, map[string]string{"If-Match": "2", "X-PGForge-Reason": "x"}); code != 503 {
		t.Fatalf("write on fenced: %d %s", code, b)
	}
	if r, _ := ctlha.LoadRole(a.dir); r.Role != ctlha.RoleFenced || r.FencedBy != 2 {
		t.Fatalf("old role file %+v", r)
	}

	// The standby is now the active controller with the full state.
	r, err := ctlha.LoadRole(sdir)
	if err != nil || r.Role != ctlha.RoleActive || r.Epoch != 2 || r.CACert != "" || r.Hold == "" {
		t.Fatalf("new role %+v %v", r, err)
	}
	if _, err := os.Stat(filepath.Join(sdir, ctlha.TokenFile)); err == nil {
		t.Fatal("the replication token was kept")
	}
	nst, err := store.Open(sdir)
	if err != nil {
		t.Fatal(err)
	}
	defer nst.Close()
	row, err := nst.GetCluster(ctx, "main")
	if err != nil || row.Version != 2 {
		t.Fatalf("cluster on the new controller: %+v %v", row, err)
	}
	if _, err := nst.Secrets(ctx, "main"); err != nil {
		t.Fatalf("secrets do not decrypt with the replicated master key: %v", err)
	}
	if id, err := nst.VerifyAudit(ctx); err != nil {
		t.Fatalf("audit chain broken at %d: %v", id, err)
	}
	log, _ := nst.AuditLog(ctx, 5)
	var actions []string
	for _, e := range log {
		actions = append(actions, e.Action)
	}
	if !strings.Contains(strings.Join(actions, " "), "controller.promote") || !strings.Contains(strings.Join(actions, " "), "controller.demote") {
		t.Fatalf("audit %v", actions)
	}

	// Failback: the fenced controller becomes a standby of the new one.
	if _, err := ctlha.Init(ctlha.InitOptions{DataDir: a.dir, Name: "ctl1", Primary: "https://ctl2:443", CACert: a.pem}); err == nil {
		t.Fatal("init over a controller state without -force")
	}
	fb, err := ctlha.Init(ctlha.InitOptions{DataDir: a.dir, Name: "ctl1", Primary: "https://ctl2:443", CACert: a.pem, Force: true})
	if err != nil || fb.MovedTo == "" {
		t.Fatalf("failback init %+v %v", fb, err)
	}
	if r, _ := ctlha.LoadRole(a.dir); r.Role != ctlha.RoleStandby || r.Epoch != 2 {
		t.Fatalf("failback role %+v", r)
	}
}

func TestFenceAndInitRules(t *testing.T) {
	dir := t.TempDir()
	if r, err := ctlha.LoadRole(dir); err != nil || r.Role != ctlha.RoleActive || r.Epoch != 1 {
		t.Fatalf("default role %+v %v", r, err)
	}
	if _, err := ctlha.Fence(dir, 1, "x"); err == nil {
		t.Fatal("fenced by the same epoch")
	}
	r, err := ctlha.Fence(dir, 3, "drill")
	if err != nil || r.Role != ctlha.RoleFenced || r.FencedBy != 3 {
		t.Fatalf("%+v %v", r, err)
	}
	// An active controller with a database cannot become a standby by mistake.
	act := t.TempDir()
	os.WriteFile(filepath.Join(act, "pgforge.db"), []byte("x"), 0o600)
	if _, err := ctlha.Init(ctlha.InitOptions{DataDir: act, Name: "ctl1", Primary: "https://x", CACert: []byte("x"), Force: true}); err == nil {
		t.Fatal("bad CA accepted")
	}
	pemCA := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: httptest.NewTLSServer(http.NotFoundHandler()).Certificate().Raw})
	if _, err := ctlha.Init(ctlha.InitOptions{DataDir: act, Name: "ctl1", Primary: "https://x", CACert: pemCA, Force: true}); err == nil || !strings.Contains(err.Error(), "demote") {
		t.Fatalf("active controller made a standby: %v", err)
	}
	for _, n := range []string{"", "Ctl", "a_b", strings.Repeat("a", 64)} {
		if ctlha.ValidName(n) == nil {
			t.Errorf("name %q accepted", n)
		}
	}
}

// newStandby registers a standby of a and pulls one archive.
func newStandby(t *testing.T, a *active) (*ctlha.Standby, string) {
	t.Helper()
	dir := t.TempDir()
	if _, err := ctlha.Init(ctlha.InitOptions{DataDir: dir, Name: "ctl2", Primary: a.ts.URL, CACert: a.pem}); err != nil {
		t.Fatal(err)
	}
	reg, _ := os.ReadFile(filepath.Join(dir, ctlha.RegistrationFile))
	if code, b := a.call(t, "POST", "/api/v1/controller/standbys", "t0ken", reg, map[string]string{"X-PGForge-Reason": "test"}); code != 200 {
		t.Fatalf("add: %d %s", code, b)
	}
	sb, err := ctlha.Open(dir, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	return sb, dir
}

var confirmed = ctlha.Checklist{OldStopped: true, AddressMoved: true, LossAccepted: true}

func TestPromoteSealed(t *testing.T) {
	ctx, pass := context.Background(), "a long passphrase"
	a := newActiveIn(t, pass)
	sb, dir := newStandby(t, a)
	// No archive was pulled yet: the promotion fetches one first.
	if _, err := sb.Promote(ctx, ctlha.PromoteOptions{Checklist: confirmed, Reason: "planned", Actor: "ops"}); err != nil {
		t.Fatal(err)
	}
	r, err := ctlha.LoadRole(dir)
	if err != nil || r.Role != ctlha.RoleActive || r.Epoch != 2 || r.Unrecorded == nil {
		t.Fatalf("%+v %v", r, err)
	}
	st, err := store.OpenWithPassphrase(dir, pass)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for range 2 { // once
		if err := ctlha.RecordPromotion(ctx, dir, st); err != nil {
			t.Fatal(err)
		}
	}
	l, err := st.AuditLog(ctx, 100)
	n := 0
	for _, e := range l {
		if e.Action == "controller.promote" && e.Actor == "ops" && strings.Contains(e.Detail, "planned") {
			n++
		}
	}
	if v, _ := st.Setting(ctx, ctlha.StandbysSetting); err != nil || n != 1 || strings.Contains(v, "ctl2") {
		t.Fatalf("%d entries, standbys %s, %v", n, v, err)
	}
	if r, _ := ctlha.LoadRole(dir); r.Unrecorded != nil || r.Role != ctlha.RoleActive {
		t.Fatalf("%+v", r)
	}
}

func TestPromoteChecksBeforeItDemotes(t *testing.T) {
	ctx := context.Background()
	a := newActive(t)
	sb, dir := newStandby(t, a)
	if _, err := sb.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rd := filepath.Join(dir, ctlha.ReplicaDir)
	names, _ := ctlha.Archives(rd)
	if err := os.WriteFile(filepath.Join(rd, names[len(names)-1]), []byte("half a file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Promote(ctx, ctlha.PromoteOptions{Checklist: confirmed, Reason: "x"}); err == nil || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatal(err)
	}
	if r, _ := ctlha.LoadRole(dir); a.fenced || r.Role != ctlha.RoleStandby {
		t.Fatalf("fenced %t, role %+v", a.fenced, r)
	}
	// An older one that restores is enough.
	if _, err := sb.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	broken := "replica-99991231T000000Z.pgfbak"
	if err := os.WriteFile(filepath.Join(rd, broken), []byte("half a file"), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := sb.Promote(ctx, ctlha.PromoteOptions{Checklist: confirmed, Reason: "x", DryRun: true})
	if err != nil || !slices.Equal(res.Unusable, []string{broken}) || res.Archive == broken {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestActivateAFencedController(t *testing.T) {
	dir := t.TempDir()
	if _, err := ctlha.Activate(dir, "ops", "x"); err == nil {
		t.Fatal("an active controller was activated")
	}
	if _, err := ctlha.Fence(dir, 5, "an agent follows epoch 5"); err != nil {
		t.Fatal(err)
	}
	if r, err := ctlha.RaiseEpoch(dir); err != nil || r.Role != ctlha.RoleFenced {
		t.Fatalf("a restore woke a fenced controller: %+v %v", r, err)
	}
	if _, err := ctlha.Activate(dir, "ops", "ctl2 is gone"); err != nil {
		t.Fatal(err)
	}
	r, err := ctlha.LoadRole(dir)
	if err != nil || !r.Writable() || r.Epoch != 6 || r.FencedBy != 0 || r.Unrecorded == nil || r.Hold == "" {
		t.Fatalf("%+v %v", r, err)
	}
	if err := ctlha.Held(dir); err != nil {
		t.Fatal(err)
	}
	if r, _ = ctlha.LoadRole(dir); r.Hold != "" || r.Epoch != 6 {
		t.Fatalf("%+v", r)
	}
	if r, err = ctlha.RaiseEpoch(dir); err != nil || r.Epoch != 7 || r.Hold == "" {
		t.Fatalf("%+v %v", r, err)
	}
}
