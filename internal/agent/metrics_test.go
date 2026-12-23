package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ca"
)

func TestMetrics(t *testing.T) {
	x := &fakeExec{}
	b := newBackup(t, x)
	root := b.Root
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindFull, Wait: true}, "schedule"); err != nil {
		t.Fatal(err)
	}
	x.fail = map[string]error{"docker exec pgbackrest pgbackrest --stanza=pgf-main --type=diff": os.ErrNotExist}
	b.Start(context.Background(), BackupRequest{Kind: KindDiff, Wait: true}, "schedule")

	root2, _ := ca.New("test")
	leaf, _ := root2.Issue(ca.Request{CommonName: "x", Usage: ca.Server})
	d := filepath.Join(root, "app/exporters/config/certs")
	os.MkdirAll(d, 0o755)
	os.WriteFile(filepath.Join(d, "exporter.crt"), leaf.CertPEM, 0o644)
	os.WriteFile(filepath.Join(d, "exporter.key"), leaf.KeyPEM, 0o600)

	s := &Server{Version: "1.2.3", Backup: b}
	var sb strings.Builder
	s.WriteMetrics(&sb, root, time.Now())
	out := sb.String()
	for _, want := range []string{
		`pgforge_agent_info{version="1.2.3"} 1`,
		`pgforge_backup_last_run_ok{kind="full",repo="1"} 1`,
		`pgforge_backup_last_run_ok{kind="diff",repo="1"} 0`,
		`pgforge_backup_last_success_timestamp_seconds{kind="full",repo="1"}`,
		`pgforge_cert_expiry_timestamp_seconds{path="/app/exporters/config/certs/exporter.crt"}`,
		"pgforge_backup_running 0",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %s in\n%s", want, out)
		}
	}
	if strings.Contains(out, `last_success_timestamp_seconds{kind="diff"`) {
		t.Error("failed run reported as success")
	}
	// A failed run does not make the success before it unknown, also not for
	// an agent that starts again.
	x.fail = map[string]error{"docker exec pgbackrest pgbackrest --stanza=pgf-main --type=full": os.ErrNotExist}
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindFull, Wait: true}, "schedule"); err != nil {
		t.Fatal(err)
	}
	b.loaded, b.state = false, BackupState{}
	sb.Reset()
	s.WriteMetrics(&sb, root, time.Now())
	for _, want := range []string{`pgforge_backup_last_run_ok{kind="full",repo="1"} 0`, `pgforge_backup_last_success_timestamp_seconds{kind="full",repo="1"} 1`} {
		if !strings.Contains(sb.String(), want) {
			t.Errorf("after a failed run: missing %s in\n%s", want, sb.String())
		}
	}
}

func TestReloadMonitoring(t *testing.T) {
	x := &fakeExec{out: map[string]string{
		"docker inspect -f {{.State.Running}} victoriametrics": "true\n",
		"docker inspect -f {{.State.Running}} vmalert":         "false\n",
	}, fail: map[string]error{"docker inspect -f {{.State.Running}} alertmanager": os.ErrNotExist}}
	o := newOps(t, x)
	done, err := o.ReloadMonitoring(context.Background())
	if err != nil || len(done) != 1 || done[0] != "victoriametrics" {
		t.Fatalf("%v %v", done, err)
	}
}
