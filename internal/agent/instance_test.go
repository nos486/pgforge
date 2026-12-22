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
}
