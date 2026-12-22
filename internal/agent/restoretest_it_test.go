package agent

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// TestRestoreTestLive runs both restore tests with the real pgBackRest and
// PostgreSQL, the WAL gap check, and a damaged file. It needs Docker, root and
// an image with both programs in PGFORGE_IT_PGBR_IMAGE, and uses
// /app/pgbackrest-repo-it on this machine.
func TestRestoreTestLive(t *testing.T) {
	image := os.Getenv("PGFORGE_IT_PGBR_IMAGE")
	if image == "" {
		t.Skip("PGFORGE_IT_PGBR_IMAGE is not set")
	}
	b := &Backup{X: OSExec{}, Root: t.TempDir(), Instance: "it"}
	// The containers mount /app/..., so the instance's directory is there.
	dir := b.dir()
	sh := func(script string) string {
		t.Helper()
		out, err := exec.Command("sh", "-c", script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return string(out)
	}
	clean := func() { sh("docker rm -f " + b.project() + " >/dev/null 2>&1; rm -rf " + dir) }
	clean()
	t.Cleanup(clean)
	sh("mkdir -p " + dir + "/config " + dir + "/data/repo")
	job, _ := json.Marshal(render.BackupJobSpec{Stanza: "it", Image: image, PGBin: "/usr/lib/postgresql/18/bin", RepoPath: "/var/lib/pgbackrest/repo", Incr: "0 0 1 1 *"})
	jobFile := b.path(render.BackupJobFile("it"))
	if err := os.MkdirAll(filepath.Dir(jobFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jobFile, job, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dir, b.path(dir)); err != nil {
		t.Fatal(err)
	}
	conf := "[global]\nrepo1-path=/var/lib/pgbackrest/repo\nrepo1-cipher-type=aes-256-cbc\nrepo1-cipher-pass=secret\nprocess-max=2\nlog-path=/tmp\nstart-fast=y\nrepo1-retention-full=2\ncompress-type=zst\n[it]\n"
	for name, tail := range map[string]string{
		"pgbackrest.conf":   "pg1-path=/tmp/pg/pgdata\npg1-user=postgres\npg1-socket-path=/tmp\n",
		"restore-test.conf": "pg1-path=/restore/pgdata\n",
	} {
		if err := os.WriteFile(dir+"/config/"+name, []byte(conf+tail), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sh("chown -R 999:999 " + dir)
	sh("docker run -d --name " + b.project() + " --user 999:999 --entrypoint sleep -v " + dir + "/config:/etc/pgbackrest:ro -v " + dir + "/data/repo:/var/lib/pgbackrest/repo " + image + " 3600")
	in := func(script string) string {
		t.Helper()
		out, err := exec.Command("docker", "exec", b.project(), "bash", "-ec", "PATH=/usr/lib/postgresql/18/bin:$PATH; q() { psql -h /tmp -U postgres -X -At -v ON_ERROR_STOP=1 -d \"$1\" -c \"$2\"; }; "+script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return string(out)
	}
	in(`mkdir /tmp/pg; initdb -D /tmp/pg/pgdata -X /tmp/pg/wal -U postgres --auth=trust -k >/dev/null
cat >> /tmp/pg/pgdata/postgresql.conf <<C
listen_addresses=''
unix_socket_directories='/tmp'
shared_preload_libraries='timescaledb'
timescaledb.telemetry_level=off
archive_mode=on
archive_command='test ! -e /tmp/drop && pgbackrest --stanza=it archive-push %p || test -e /tmp/drop'
C
pg_ctl -D /tmp/pg/pgdata -w -l /tmp/pg.log start >/dev/null
pgbackrest --stanza=it stanza-create
q postgres "create database \"it's small\""; q postgres "create database big"
q "it's small" "create table t as select generate_series(1,1000) g"
q big "create extension timescaledb"
q big "create table h(ts timestamptz not null, v text)"; q big "select create_hypertable('h','ts')"
q big "insert into h select now()-g*interval '1 minute', md5(g::text) from generate_series(1,300000) g"
pgbackrest --stanza=it --type=full backup
q big "update h set v=v where random()<0.1"
pgbackrest --stanza=it --type=incr backup
q big "insert into h select now()+g*interval '1 minute', md5(g::text) from generate_series(1,50000) g"
q postgres "select pg_switch_wal()"; sleep 3`)

	test := func(mode string) *BackupRun {
		t.Helper()
		start := time.Now()
		run, err := b.Start(context.Background(), BackupRequest{Kind: KindRestoreTest, Wait: true, Mode: mode}, "controller")
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: ok=%v mode=%s after %s %s\n%s", mode, run.OK, run.Mode, time.Since(start).Round(time.Second), run.Error, run.Output)
		return run
	}
	if run := test(spec.RestoreTestFull); !run.OK || !strings.Contains(run.Output, "it's small (tables: 1)") || !strings.Contains(run.Output, "big (") {
		t.Fatal("full")
	}
	sampleMax = 20 << 20 // the small database fits, big does not
	t.Cleanup(func() { sampleMax = restoreTestSampleMax })
	if run := test(spec.RestoreTestSample); !run.OK || !strings.Contains(run.Output, "are compared: big (") {
		t.Fatal("sample")
	}

	// WAL is dropped while archiving reports success, as pgBackRest does when its queue is full.
	in(`touch /tmp/drop; for i in 1 2; do q big "insert into h values (now(), 'x')"; q postgres "select pg_switch_wal()"; done; sleep 2; rm /tmp/drop
q big "insert into h values (now(), 'x')"; q postgres "select pg_switch_wal()"; sleep 2`)
	later := time.Now().Add(archiveSettle + time.Minute)
	b.TickArchive(later)
	st := b.Status(later)
	if a := st.Archive["1"]; a == nil || a.Missing != 2 || a.Until == nil {
		t.Fatalf("%+v", a)
	}
	for b.Status(later).Running != "" {
		time.Sleep(100 * time.Millisecond)
	}
	if run := b.Status(later).Last[KindIncr]; run == nil || !run.OK || run.Trigger != TriggerGap {
		t.Fatalf("%+v", run)
	}
	b.TickArchive(later.Add(archiveEvery1))
	if a := b.Status(later).Archive["1"]; a.Missing != 0 {
		t.Fatalf("the new backup closes the gap: %+v", a)
	}

	// One damaged file of the large database: only the checksum
	// comparison can see it. The file is of the newest backup: a sample leaves out
	// files that only older backups use.
	sh(`f=$(find ` + dir + `/data/repo/backup/it/$(ls ` + dir + `/data/repo/backup/it | grep I$ | tail -1) -path '*pg_data/base*' -name '*.zst' -size +200k | head -1); test -n "$f" && printf XXXXXXXX | dd of="$f" bs=1 seek=5000 conv=notrunc 2>/dev/null`)
	if run := test(spec.RestoreTestSample); run.OK || !strings.Contains(run.Error, "checksum invalid: 1") {
		t.Fatal("the damage was not found")
	}
}
