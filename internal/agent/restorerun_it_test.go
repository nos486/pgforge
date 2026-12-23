package agent

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestInPlaceLive restores a data directory in place with the real pgBackRest and
// PostgreSQL: the agent restarts while the files are copied, and the repository is
// out of reach when the replay begins. It needs Docker, root and an image with
// both programs in PGFORGE_IT_PGBR_IMAGE, and uses /app/postgres and
// /app/pgbackrest on this machine.
func TestInPlaceLive(t *testing.T) {
	image := os.Getenv("PGFORGE_IT_PGBR_IMAGE")
	if image == "" {
		t.Skip("PGFORGE_IT_PGBR_IMAGE is not set")
	}
	for _, d := range []string{"/app/postgres", "/app/pgbackrest"} {
		if _, err := os.Stat(d); err == nil {
			t.Fatalf("%s exists: this looks like a PGForge server", d)
		}
	}
	sh := func(script string) string {
		t.Helper()
		out, err := exec.Command("sh", "-ec", script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	root := t.TempDir()
	t.Cleanup(func() {
		sh("docker rm -f it-maker " + pitrInPlaceFiles + " " + pitrRecoverName + " >/dev/null 2>&1 || true; rm -rf /app/postgres /app/pgbackrest")
	})
	sh("mkdir -p /app/postgres/config /app/postgres/data/pgdata /app/postgres/data/wal /app/pgbackrest/config /app/pgbackrest/data/spool/repo /app/pgbackrest/logs " + root + "/app; ln -s /app/postgres /app/pgbackrest " + root + "/app/")
	conf := "[global]\nrepo1-path=/var/spool/pgbackrest/repo\nlog-path=/tmp\nstart-fast=y\nrepo1-retention-full=9\n[it]\npg1-path=/var/lib/postgresql/data/pgdata\npg1-user=postgres\npg1-socket-path=/tmp\n"
	if err := os.WriteFile("/app/pgbackrest/config/pgbackrest.conf", []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	sh("chown -R 999:999 /app/postgres /app/pgbackrest; chmod 700 /app/postgres/data/pgdata")
	mounts := "--network host --user 999:999 -v /app/postgres/config:/etc/patroni:ro -v " + pgDataHost + ":/var/lib/postgresql/data/pgdata -v " + pgWALHost + ":/var/lib/postgresql/wal" +
		" -v /app/pgbackrest/config:/etc/pgbackrest:ro -v /app/pgbackrest/data/spool:/var/spool/pgbackrest "
	in := func(script string) string {
		t.Helper()
		out, err := exec.Command("docker", "exec", "it-maker", "bash", "-ec", `PATH=/usr/lib/postgresql/18/bin:$PATH; D=/var/lib/postgresql/data/pgdata
q() { psql -h /tmp -U postgres -X -At -v ON_ERROR_STOP=1 -c "$1"; }
`+script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	maker := func() { sh("docker run -d --name it-maker --entrypoint sleep " + mounts + image + " 3600") }
	maker()
	in(`initdb -D $D -X /var/lib/postgresql/wal/pg18 -U postgres --auth=trust -k >/dev/null
cat >> $D/postgresql.conf <<C
listen_addresses=''
unix_socket_directories='/tmp'
archive_mode=on
archive_command='pgbackrest --stanza=it archive-push %p'
C
pg_ctl -D $D -w -l /tmp/pg.log start >/dev/null; pgbackrest --stanza=it stanza-create
q "create table t as select g id from generate_series(1,1000) g"; pgbackrest --stanza=it --type=full backup
for i in 1 2 3; do q "insert into t select g from generate_series(1,1000) g"; q "select pg_switch_wal()" >/dev/null; done
pg_ctl -D $D -w stop >/dev/null`)
	sh("docker rm -f it-maker")

	b := &Backup{X: OSExec{}, Root: root}
	req := PITRRestoreRequest{Target: PITRTarget{Type: TargetLatest}, Set: sh("ls /app/pgbackrest/data/spool/repo/backup/it | grep 'F$'"), Stanza: "it", Image: image, PGMajor: 18}
	// What the agent left when it was stopped during the copy.
	p := &PITR{B: b}
	p.loaded, p.restoreReq = true, &req
	p.restore = &PITRRun{Kind: "in-place", Set: req.Set, Status: PITRRunning, Step: restoreFiles, Started: time.Now().UTC()}
	p.save()
	sh("docker run -d --name " + pitrInPlaceFiles + " " + mounts + image + " pgbackrest --stanza=it --delta --link-map=pg_wal=/var/lib/postgresql/wal/pg18 --log-level-console=detail --set=" + req.Set + " --type=default restore")
	sh("docker wait " + pitrInPlaceFiles)
	sh("mv /app/pgbackrest/data/spool/repo /app/pgbackrest/data/spool/away")

	p = &PITR{B: b}
	if got := p.RestoreStatus().Progress; !strings.Contains(got, "100.00%") {
		t.Errorf("progress %q", got)
	}
	p.Resume()
	time.Sleep(20 * time.Second)
	st := p.RestoreStatus()
	if st.Status != PITRRunning || st.Step != restoreRecover {
		t.Fatalf("the replay did not wait for the repository: %+v", st)
	}
	t.Logf("repository away: %s", sh("docker logs --tail 3 "+pitrRecoverName+" 2>&1"))
	sh("mv /app/pgbackrest/data/spool/away /app/pgbackrest/data/spool/repo")
	for i := 0; i < 180 && st.Status == PITRRunning; i++ {
		time.Sleep(time.Second)
		st = p.RestoreStatus()
	}
	if st.Status != PITRDone {
		t.Fatalf("%+v", st)
	}
	t.Log(st.Log)
	if link, _ := os.Readlink(filepath.Join(pgDataHost, "pg_wal")); link != "/var/lib/postgresql/wal/pg18" {
		t.Fatalf("pg_wal is %q", link)
	}
	maker()
	if got := in(`pg_ctl -D $D -w -l /tmp/pg.log start >/dev/null; q "select count(*) from t"`); got != "4000" {
		t.Fatalf("%s rows, want 4000: the recovery ended too early", got)
	}
}
