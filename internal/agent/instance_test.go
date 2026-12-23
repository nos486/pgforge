package agent

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Two clusters keep their backups on this server: each request, schedule,
// state and metric belongs to one of them.
func TestBackupInstances(t *testing.T) {
	x := &fakeExec{}
	s := &Server{Version: "t", Backup: newBackup(t, x), Ops: &Ops{X: x}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	root := s.Backup.Root
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Name, c.Backup.Stanza, c.Backup.OwnInstance = "second", "pgf-second", true
	c.Backup.DiffSchedule = "30 2 * * *"
	job, _ := render.BackupJob(c)
	if err := os.WriteFile(filepath.Join(root, render.BackupJobFile("second")), job, 0o600); err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	call := func(method, path, instance, body string) (int, string) {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set(instanceHeader, instance)
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: ControllerCN}}}}}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	if code, out := call(http.MethodPost, "/v1/backup/run", "second", `{"kind":"check","wait":true}`); code != 200 {
		t.Fatalf("%d %s", code, out)
	}
	if l := x.lines(); l[len(l)-1] != "docker exec pgbackrest-repo-second pgbackrest --stanza=pgf-second check" {
		t.Fatalf("%v", l)
	}
	if _, out := call(http.MethodGet, "/v1/backup/status", "", ""); strings.Contains(out, `"check"`) {
		t.Errorf("the first repository shows the run of the second: %s", out)
	}
	if code, _ := call(http.MethodGet, "/v1/backup/status", "../x", ""); code != 400 {
		t.Errorf("a bad name: %d", code)
	}
	for q, want := range map[string]bool{"": false, "?backup_instance=second": true, "?backup_instance=-": false} {
		if _, out := call(http.MethodGet, "/metrics"+q, "", ""); strings.Contains(out, `kind="check"`) != want {
			t.Errorf("metrics%s: %s", q, out)
		}
	}

	// Its own schedule starts its own backup.
	s.backupTick(time.Date(2026, 12, 22, 2, 30, 0, 0, location(c.Timezone)))
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(strings.Join(x.lines(), "\n"), "docker exec pgbackrest-repo-second pgbackrest --stanza=pgf-second --type=diff backup") {
		if time.Now().After(deadline) {
			t.Fatalf("no scheduled backup: %v", x.lines())
		}
		time.Sleep(10 * time.Millisecond)
	}
	a, _ := s.instance("second")
	for a.backup.Status(time.Now()).Running != "" {
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Contains(strings.Join(x.lines(), "\n"), "exec pgbackrest pgbackrest --stanza=pgf-main --type") {
		t.Error("the first repository was backed up too")
	}

	// Its table and database backups are apart as well.
	first := &Logical{B: s.Backup}
	for _, f := range []func(*Logical) string{
		func(l *Logical) string { return l.root() },
		func(l *Logical) string { return l.dir("20260101-000000-abcdef") },
		func(l *Logical) string { return l.piecePath("abcd", false) },
		func(l *Logical) string { return l.B.own(logicalStatePath) },
		func(l *Logical) string { return l.B.own(logicalContainer) },
	} {
		if f(first) == f(a.logical) {
			t.Errorf("shared by both: %s", f(first))
		}
	}
	jobs := `{"timezone":"UTC","hosts":[],"port":5432,"image":"r/p:1","jobs":[{"name":"orders","level":"table","database":"shop","tables":["public.orders"],"schedule":"0 3 * * *","keep":1}]}`
	if err := os.WriteFile(filepath.Join(root, render.LogicalJobsFile("second")), []byte(jobs), 0o600); err != nil {
		t.Fatal(err)
	}
	s.backupTick(time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC))
	if _, err := os.Stat(s.Backup.path(a.logical.B.own(logicalStatePath))); err != nil {
		t.Errorf("the schedule of the second did not run: %v", err)
	}
	if _, err := os.Stat(s.Backup.path(logicalStatePath)); err == nil {
		t.Error("the schedule ran for the first repository")
	}
	// The second tick also makes up for backups of the day before; they write
	// their state when they end.
	waitIdle(t, s.Backup)
	waitIdle(t, a.backup)
	for i := 0; i < 500; i++ {
		if st := a.logical.Status(time.Now()); st.Run == nil || st.Run.Status != PITRRunning {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A cluster sees the container of its own repository only.
func TestMonitorHidesOtherRepositories(t *testing.T) {
	m := &Monitor{parts: map[string][]byte{"slow": []byte(`a{container="etcd"} 1
a{container="pgbackrest"} 1
a{container="pgbackrest-server"} 1
a{container="pgbackrest-repo-second",project="pgbackrest-repo-second"} 1
`)}}
	for own, want := range map[string]string{"": "etcd pgbackrest-server", "pgbackrest": "etcd pgbackrest pgbackrest-server", "pgbackrest-repo-second": "etcd pgbackrest-server pgbackrest-repo-second"} {
		var b strings.Builder
		m.WriteMetrics(&b, own)
		var got []string
		for _, l := range strings.Split(strings.TrimSpace(b.String()), "\n") {
			got = append(got, strings.Split(l, `"`)[1])
		}
		if strings.Join(got, " ") != want {
			t.Errorf("%q: %v", own, got)
		}
	}
}
