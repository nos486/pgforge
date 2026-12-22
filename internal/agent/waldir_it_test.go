package agent

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestWALPlaceLive checks with the real pgBackRest and PostgreSQL that the WAL
// is on its own disk after an in-place restore and after a move. It needs
// Docker, root and an image with both programs in PGFORGE_IT_PGBR_IMAGE, and
// uses /app/postgres and /app/pgbackrest on this machine.
func TestWALPlaceLive(t *testing.T) {
	image := os.Getenv("PGFORGE_IT_PGBR_IMAGE")
	if image == "" {
		t.Skip("PGFORGE_IT_PGBR_IMAGE is not set")
	}
	if _, err := os.Stat("/app/postgres"); err == nil {
		t.Fatal("/app/postgres exists on this machine")
	}
	sh := func(script string) string {
		t.Helper()
		out, err := exec.Command("sh", "-ec", script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	const name = "pgforge-it-wal"
	t.Cleanup(func() {
		sh("docker rm -f " + name + " " + pitrRecoverName + " >/dev/null 2>&1; umount /app/postgres/data/wal || true; rm -rf /app/postgres /app/pgbackrest")
	})
	sh(`mkdir -p /app/postgres/config /app/postgres/data/pgdata /app/postgres/data/wal /app/pgbackrest/config /app/pgbackrest/data/spool/repo /app/pgbackrest/logs
mount -t tmpfs -o size=1g tmpfs /app/postgres/data/wal
cat > /app/pgbackrest/config/pgbackrest.conf <<C
[global]
repo1-path=/var/spool/pgbackrest/repo
log-path=/var/log/pgbackrest
lock-path=/tmp/lock
start-fast=y
[it]
pg1-path=/var/lib/postgresql/data/pgdata
pg1-socket-path=/tmp
pg1-user=postgres
C
chown -R 999:999 /app/postgres /app/pgbackrest; chmod 700 /app/postgres/data/pgdata`)
	mounts := " -v /app/postgres/data/pgdata:/var/lib/postgresql/data/pgdata -v /app/postgres/data/wal:/var/lib/postgresql/wal -v /app/pgbackrest/config:/etc/pgbackrest:ro -v /app/pgbackrest/data/spool:/var/spool/pgbackrest -v /app/pgbackrest/logs:/var/log/pgbackrest "
	const bin, data = "/usr/lib/postgresql/18/bin/", "/var/lib/postgresql/data/pgdata"
	in := func(script string) string { t.Helper(); return sh("docker exec " + name + " sh -ec '" + script + "'") }
	start := func() {
		t.Helper()
		sh("docker rm -f " + name + " >/dev/null 2>&1 || true; docker run -d --name " + name + " --user 999:999 --entrypoint " + bin + "postgres" + mounts + image + " -D " + data)
		sh("for i in $(seq 100); do docker exec " + name + " " + bin + "psql -h /tmp -U postgres -Atc 'select pg_is_in_recovery()' 2>/dev/null | grep -q f && exit 0; sleep .2; done; docker logs " + name + "; exit 1")
	}
	stop := func() { t.Helper(); sh("docker stop -t 60 " + name) }
	// As an older PGForge made the first server: the WAL is on the mount point itself.
	sh("docker run --rm --user 999:999 --entrypoint " + bin + "initdb" + mounts + image + " -D " + data + " --waldir=/var/lib/postgresql/wal -U postgres --auth=trust -k")
	sh(`cat >> /app/postgres/data/pgdata/postgresql.conf <<C
unix_socket_directories='/tmp'
listen_addresses=''
archive_mode=on
archive_command='pgbackrest --stanza=it archive-push %p'
C
touch /app/postgres/data/wal/.ballast`)
	start()
	in("pgbackrest --stanza=it stanza-create; " + bin + "psql -h /tmp -U postgres -c \"create table t as select 1 a\"; pgbackrest --stanza=it --type=full backup")
	set := sh("ls /app/pgbackrest/data/spool/repo/backup/it | grep F$")
	stop()

	p := &PITR{B: &Backup{X: OSExec{}, Root: "/"}}
	wait := func(run *PITRRun, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		for run.Status == PITRRunning {
			time.Sleep(200 * time.Millisecond)
			run = p.RestoreStatus()
		}
		t.Logf("%s\n%s", run.Error, run.Log)
		if run.Status != PITRDone {
			t.Fatal(run.Status)
		}
	}
	check := func(step string) {
		t.Helper()
		loc := locateWAL("/")
		if loc.InData || !loc.OtherDisk || loc.Dir != "/app/postgres/data/wal/pg18" {
			t.Fatalf("%s: %+v", step, loc)
		}
		if ls := sh("ls -A /app/postgres/data/wal"); ls != ".ballast\npg18" {
			t.Fatalf("%s: left on the WAL disk:\n%s", step, ls)
		}
		if u, err := walFS("/", statfs); err != nil || u.SizeBytes != 1<<30 {
			t.Fatalf("%s: %+v %v", step, u, err)
		}
		start()
		if got := in(bin + "psql -h /tmp -U postgres -Atc \"insert into t values (2) returning (select count(*) from t)\""); !strings.HasPrefix(got, "1") {
			t.Fatalf("%s: rows %s", step, got)
		}
		stop()
		sh(`docker start ` + name + `; sleep 1; docker exec ` + name + ` ` + bin + `psql -h /tmp -U postgres -c "delete from t where a = 2"; docker stop -t 60 ` + name)
	}
	req := PITRRestoreRequest{Target: PITRTarget{Type: TargetLatest}, Set: set, Stanza: "it", Image: image, PGMajor: 18}
	wait(p.StartRestore(context.Background(), req))
	check("restore over a link to the mount point")

	// A server cloned by an older PGForge.
	inData := func() {
		sh("cd /app/postgres/data; rm pgdata/pg_wal; mv wal/pg18 pgdata/pg_wal; ls pgdata/pg_wal | head -3")
		if loc := locateWAL("/"); !loc.InData || !loc.OtherDisk || loc.Dir != "/app/postgres/data/pgdata/pg_wal" {
			t.Fatalf("%+v", loc)
		}
		if u, err := walFS("/", statfs); err != nil || u.SizeBytes == 1<<30 {
			t.Fatalf("%+v %v", u, err)
		}
	}
	mv := WALMoveRequest{Image: image, PGMajor: 18}
	inData()
	wait(p.StartWALMove(context.Background(), mv))
	check("move")

	// The move was interrupted between its two last steps.
	inData()
	sh("cd /app/postgres/data; cp -a pgdata/pg_wal wal/pg18; mv pgdata/pg_wal pgdata/pg_wal.moved")
	wait(p.StartWALMove(context.Background(), mv))
	if loc := locateWAL("/"); loc.InData || sh("ls /app/postgres/data/pgdata | grep -c moved || true") != "0" {
		t.Fatalf("%+v", loc)
	}

	inDataAgain := sh("readlink /app/postgres/data/pgdata/pg_wal")
	sh("cd /app/postgres/data; rm pgdata/pg_wal; mv wal/" + inDataAgain[strings.LastIndex(inDataAgain, "/")+1:] + " pgdata/pg_wal; rm -rf wal/pg18*")
	wait(p.StartRestore(context.Background(), PITRRestoreRequest{Target: PITRTarget{Type: TargetLatest}, Set: set, Stanza: "it", Image: image, PGMajor: 18}))
	check("restore over a plain directory")
}
