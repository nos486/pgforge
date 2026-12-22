package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPosition(t *testing.T) {
	x := &sqlExec{rules: []sqlRule{{match: "pg_last_wal_receive_lsn", out: `{"now":"2026-12-21T10:00:00Z","in_recovery":true,"timeline":3,` +
		`"current_lsn":null,"receive_lsn":"0/5000000","replay_lsn":"0/4F00000","replay_timestamp":"2026-12-21T09:59:58Z","wal_receiver":"streaming","sender_host":"10.50.0.100"}`}}}
	p, err := (&Ops{X: x}).Position(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !p.InRecovery || p.ReceiveLSN != "0/5000000" || p.WALReceiver != "streaming" || p.ReplayTimestamp == nil {
		t.Fatalf("%+v", p)
	}
	if v, ok := LSN("1/10"); !ok || v != 1<<32|16 {
		t.Fatalf("LSN %d", v)
	}
}

func TestSlotMetrics(t *testing.T) {
	x := &sqlExec{rules: []sqlRule{{match: "pg_replication_slots", out: `[{"slot":"dr_site","active":false,"retained":123456},{"slot":"pg_node2","active":true,"retained":null}]`}}}
	var b strings.Builder
	(&Ops{X: x}).WriteSlotMetrics(context.Background(), &b)
	if !strings.Contains(b.String(), `pgforge_pg_replication_slot_retained_bytes{slot="dr_site",active="false"} 123456`) || strings.Contains(b.String(), "pg_node2") {
		t.Fatalf("%s", b.String())
	}
}

func TestSetAsideData(t *testing.T) {
	x := &fakeExec{out: map[string]string{"docker inspect -f {{.State.Running}} postgres": "false\n"}}
	p := &PITR{B: &Backup{X: x, Root: t.TempDir()}}
	if _, err := p.SetAsideData(context.Background(), "../x", time.Now()); err == nil {
		t.Fatal("bad suffix accepted")
	}
	data := filepath.Join(p.B.Root, pgDataHost)
	_ = os.MkdirAll(data, 0o700)
	_ = os.WriteFile(filepath.Join(data, "PG_VERSION"), []byte("18\n"), 0o600)
	// The server lost power: a rebuild takes it, an in-place restore does not.
	_ = os.WriteFile(filepath.Join(data, "postmaster.pid"), []byte("1\n"), 0o600)
	if err := p.StopForRebuild(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := p.StopPostgres(context.Background()); err == nil {
		t.Fatal("an unclean shutdown was accepted for a restore")
	}
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	msg, err := p.SetAsideData(context.Background(), "dr-rebuild", now)
	if err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(p.B.Root, pgDataParentHost, "pgdata.dr-rebuild-20261221T100000")
	if _, err := os.Stat(filepath.Join(kept, "PG_VERSION")); err != nil || !strings.Contains(msg, kept) {
		t.Fatalf("%s: %v", msg, err)
	}
	if ents, _ := os.ReadDir(data); len(ents) != 0 {
		t.Fatal("the new data directory must be empty")
	}
	if msg, err := p.SetAsideData(context.Background(), "dr-rebuild", now); err != nil || !strings.Contains(msg, "nothing to set aside") {
		t.Fatalf("%s %v", msg, err)
	}
}
