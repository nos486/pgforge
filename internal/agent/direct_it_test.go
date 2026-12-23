package agent

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestDirectLive: the backup server is gone. A database server still archives to
// the second repository, takes a backup into it and checks it, with the real
// pgBackRest and PostgreSQL (see TestInPlaceLive for what it needs). repo2 is a
// directory here instead of S3.
func TestDirectLive(t *testing.T) {
	image := os.Getenv("PGFORGE_IT_PGBR_IMAGE")
	if image == "" {
		t.Skip("PGFORGE_IT_PGBR_IMAGE is not set")
	}
	sh := func(script string) string {
		t.Helper()
		out, err := exec.Command("sh", "-ec", script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	if exec.Command("docker", "inspect", pgContainer).Run() == nil {
		t.Fatal("a container named postgres exists: this looks like a PGForge server")
	}
	root := t.TempDir()
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", pgContainer).Run() })
	// The agent looks for S3; the environment makes a directory of it for pgBackRest.
	conf := "[global]\nrepo1-host=192.0.2.1\nrepo1-host-type=tls\nrepo1-host-port=8432\nrepo1-host-ca-file=/tmp/c/server.crt\nrepo1-host-cert-file=/tmp/c/server.crt\nrepo1-host-key-file=/tmp/c/server.key\n" +
		"repo2-type=s3\nrepo2-s3-endpoint=x\nrepo2-s3-region=x\nrepo2-s3-bucket=x\nrepo2-s3-key=x\nrepo2-s3-key-secret=x\n" +
		"repo2-path=/tmp/repo2\nrepo2-retention-full=2\nlog-path=/tmp\nlock-path=/tmp/lock\nspool-path=/tmp/spool\narchive-async=y\narchive-push-queue-max=20GiB\nstart-fast=y\ndelta=y\nlog-level-console=warn\n" +
		"[it]\npg1-path=/var/lib/postgresql/data/pgdata\npg1-socket-path=/tmp\n[global:archive-push]\nio-timeout=20\n"
	sh("mkdir -p " + root + "/app/pgbackrest/config " + root + pgDataHost + "; chmod -R a+rx " + root)
	if err := os.WriteFile(root+"/app/pgbackrest/config/pgbackrest.conf", []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	uid := sh("docker run --rm --entrypoint id " + image + " -u postgres")
	sh("chown -R " + uid + " " + root + "/app; docker run -d --name " + pgContainer + " --user postgres --entrypoint sleep -e PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf -e PGBACKREST_REPO2_TYPE=posix" +
		" -v " + root + "/app/pgbackrest/config:/etc/pgbackrest:ro -v " + root + pgDataHost + ":/var/lib/postgresql/data/pgdata " + image + " 3600")
	in := func(script string) string {
		t.Helper()
		out, err := exec.Command("docker", "exec", pgContainer, "bash", "-ec", `PATH=/usr/lib/postgresql/18/bin:$PATH; D=/var/lib/postgresql/data/pgdata
q() { psql -h /tmp -U postgres -X -At -v ON_ERROR_STOP=1 -c "$1"; }
`+script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	in(`mkdir -p /tmp/c; openssl req -x509 -newkey rsa:2048 -nodes -keyout /tmp/c/server.key -out /tmp/c/server.crt -subj /CN=x -days 1 2>/dev/null; chmod 600 /tmp/c/server.key
initdb -D $D -U postgres --auth=trust -k >/dev/null
cat >> $D/postgresql.conf <<C
listen_addresses=''
unix_socket_directories='/tmp'
archive_mode=on
archive_command='pgbackrest --stanza=it archive-push %p'
C
pg_ctl -D $D -w -l /tmp/pg.log start >/dev/null
# The stanza was made while both repositories were there.
sed 's/^repo1-host.*//; s/^\[global\]/[global]\nrepo1-path=\/tmp\/repo1/' /etc/pgbackrest/pgbackrest.conf > /tmp/both.conf
pgbackrest --config=/tmp/both.conf --stanza=it stanza-create
q "create table t as select g id from generate_series(1,1000) g"`)

	// WAL alone, the way it was: only the first segments of the queue get there.
	in(`for i in $(seq 12); do q "insert into t values (0)"; q "select pg_switch_wal()" >/dev/null; done; q "delete from t where id = 0"`)
	arrived := func() string { return in(`find /tmp/repo2/archive -name '0000*.gz' | wc -l`) }
	time.Sleep(50 * time.Second)
	t.Logf("%s of 12 segments reached the second repository without help", arrived())
	r := &WALRelief{X: OSExec{}, Root: root, Log: slog.New(slog.NewTextHandler(os.Stderr, nil))}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			r.Tick(ctx, time.Now().Add(10*time.Minute))
			time.Sleep(time.Second)
		}
	}()
	defer func() { cancel(); <-done }()
	for i := 0; arrived() < "12" || len(arrived()) < 2; i++ {
		if i > 60 {
			t.Fatalf("%s segments\n%s", arrived(), in("ls -la $D/pg_wal/archive_status"))
		}
		time.Sleep(time.Second)
	}
	if n, _ := r.waiting(); len(n) < 12 {
		t.Fatalf("PostgreSQL must keep the WAL for the backup server: %v", n)
	}

	b := (&Backup{X: OSExec{}, Root: root}).newDirect()
	for _, kind := range []string{KindFull, KindIncr} {
		run, err := b.Start(t.Context(), BackupRequest{Kind: kind, Repo: 2, Wait: true}, "controller")
		if err != nil || !run.OK {
			t.Fatalf("%v %+v\n%s", err, run, in("tail -30 /tmp/*.log"))
		}
		t.Logf("%s backup from the database server took %s: %s", kind, run.Finished.Sub(run.Started).Round(time.Second), run.Output)
		in(`q "insert into t select g from generate_series(1,1000) g"; q "select pg_switch_wal()" >/dev/null`)
	}
	at := time.Now()
	for i := 0; ; i++ {
		res, err := (&PITR{B: b}).Check(t.Context(), PITRTarget{Type: TargetTime, Time: at.UTC().Format(time.RFC3339), Repo: 2}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Backups) != 2 || res.Backup == nil {
			t.Fatalf("%+v", res)
		}
		if res.OK {
			t.Logf("%d segments, %s to %s, after %s", res.WAL.Segments, res.WAL.NeededFrom, res.WAL.NeededTo, time.Since(at).Round(time.Second))
			break
		}
		if i > 60 {
			t.Fatalf("%v", res.Problems)
		}
		in(`q "insert into t values (0)"; q "select pg_switch_wal()" >/dev/null`)
		time.Sleep(3 * time.Second)
	}
	if st := b.Status(time.Now()); st.Repo2[KindIncr] == nil || !st.Repo2[KindIncr].OK {
		t.Fatalf("%+v", st)
	}
}
