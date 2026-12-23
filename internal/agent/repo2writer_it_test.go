package agent

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// TestRepo2WriterLive: the backup server and the primary start a backup into the same
// repo2 (a real MinIO) while the data changes. Exactly one writes, and verify
// finds the backups sound. It needs PGFORGE_IT_PGBR_IMAGE and the MinIO program in
// PGFORGE_IT_MINIO.
func TestRepo2WriterLive(t *testing.T) {
	image, minio := os.Getenv("PGFORGE_IT_PGBR_IMAGE"), os.Getenv("PGFORGE_IT_MINIO")
	if image == "" || minio == "" {
		t.Skip("PGFORGE_IT_PGBR_IMAGE and PGFORGE_IT_MINIO are not set")
	}
	const repoHost = "pgbackrest" // the container of the backup server
	for _, n := range []string{pgContainer, repoHost} {
		if exec.Command("docker", "inspect", n).Run() == nil {
			t.Fatalf("a container named %s exists: this looks like a PGForge server", n)
		}
	}
	sh := func(script string) string {
		t.Helper()
		out, err := exec.Command("bash", "-ec", script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	root := t.TempDir()
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", pgContainer, repoHost).Run() })
	cfg := root + "/app/pgbackrest/config"
	sh("mkdir -p " + cfg + "/certs " + root + "/m/certs " + root + "/m/data " + root + "/shared; chmod -R a+rx " + root + `
openssl req -x509 -newkey rsa:2048 -nodes -keyout ` + root + `/m/certs/private.key -out ` + root + `/m/certs/public.crt -subj /CN=x -addext subjectAltName=IP:127.0.0.1 -days 1 2>/dev/null
cp ` + root + `/m/certs/public.crt ` + cfg + `/certs/ca.crt`)
	srv := exec.Command(minio, "server", "--quiet", "--certs-dir", root+"/m/certs", "--address", "127.0.0.1:19443", "--console-address", "127.0.0.1:19444", root+"/m/data")
	srv.Env = append(os.Environ(), "MINIO_ROOT_USER=pgforgeuser", "MINIO_ROOT_PASSWORD=pgforgepassword")
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Process.Kill(); _ = srv.Wait() })
	conf := `[global]
repo2-type=s3
repo2-s3-endpoint=127.0.0.1
repo2-storage-port=19443
repo2-s3-region=us-east-1
repo2-s3-bucket=pgbackrest
repo2-s3-uri-style=path
repo2-s3-key=pgforgeuser
repo2-s3-key-secret=pgforgepassword
repo2-storage-ca-file=/etc/pgbackrest/certs/ca.crt
repo2-path=/pgf
repo2-retention-full=9
log-path=/tmp
lock-path=/tmp/lock
spool-path=/tmp/spool
start-fast=y
compress-type=gz
compress-level=9
process-max=1
log-level-console=info
[it]
pg1-path=/shared/data
pg1-socket-path=/shared
`
	if err := os.WriteFile(cfg+"/pgbackrest.conf", []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := readRepo2(root, "/app/pgbackrest")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := r.EnsureBucket(t.Context(), time.Minute); err != nil {
		t.Fatal(out, err)
	}
	uid := sh("docker run --rm --entrypoint id " + image + " -u postgres")
	sh("chown -R " + uid + " " + root + "/shared")
	for _, n := range []string{pgContainer, repoHost} { // each with locks of its own
		sh("docker run -d --name " + n + " --network host --user postgres --entrypoint sleep -e PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf -v " +
			cfg + ":/etc/pgbackrest:ro -v " + root + "/shared:/shared " + image + " 3600")
	}
	in := func(script string) string {
		t.Helper()
		out, err := exec.Command("docker", "exec", pgContainer, "bash", "-ec", "PATH=/usr/lib/postgresql/18/bin:$PATH; "+script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	in(`initdb -D /shared/data -U postgres --auth=trust -k >/dev/null
printf "listen_addresses=''\nunix_socket_directories='/shared'\narchive_mode=on\narchive_timeout=0\nmax_wal_size=4GB\narchive_command='pgbackrest --stanza=it archive-push %%p'\n" >> /shared/data/postgresql.conf
pg_ctl -D /shared/data -w -l /tmp/pg.log start >/dev/null
pgbackrest --stanza=it stanza-create >/dev/null
for t in 1 2 3; do psql -h /shared -U postgres -qc "create table t$t as select g, md5(g::text)||md5((g*7)::text) x from generate_series(1,2000000) g"; done
psql -h /shared -U postgres -qc checkpoint
until [ -z "$(ls /shared/data/pg_wal/archive_status | grep ready)" ]; do sleep 1; done`)

	job := root + render.BackupJobFile("")
	sh("mkdir -p " + filepath.Dir(job))
	if err := os.WriteFile(job, []byte(`{"stanza":"it","repo2":"s3"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Backup{X: OSExec{}, Root: root}
	db := host.newDirect()
	start := func(b *Backup, kind string) *BackupRun {
		t.Helper()
		run, err := b.Start(t.Context(), BackupRequest{Kind: kind, Repo: 2, Wait: true}, "controller")
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	load := exec.Command("docker", "exec", pgContainer, "bash", "-c", `while psql -h /shared -U postgres -qc "update t1 set x = md5(x) where g % 10000 = $((RANDOM % 10000))"; do sleep 2; done`)
	_ = load.Start()
	first := make(chan *BackupRun)
	go func() {
		run, err := host.Start(t.Context(), BackupRequest{Kind: KindFull, Repo: 2, Wait: true}, "schedule")
		if err != nil {
			run = &BackupRun{Error: err.Error()}
		}
		first <- run
	}()
	time.Sleep(repo2WriterSettle + 10*time.Second)
	second := start(db, KindFull)
	if second.OK || !strings.Contains(second.Error, ErrRepo2InUse.Error()) {
		t.Fatalf("both write: %+v", second)
	}
	t.Log(second.Error)
	if run := <-first; !run.OK {
		t.Fatalf("%+v", run)
	} else {
		t.Logf("the first took %s", run.Finished.Sub(run.Started))
	}
	if run := start(db, KindIncr); !run.OK {
		t.Fatalf("not free after the first: %+v", run)
	}

	// The backup server loses power during a full backup: no mark from it any more,
	// and its unfinished backup is not resumed at once.
	stale := repo2WriterStale
	repo2WriterStale = time.Second
	t.Cleanup(func() { repo2WriterStale = stale })
	go func() {
		run, _ := host.Start(t.Context(), BackupRequest{Kind: KindFull, Repo: 2, Wait: true}, "schedule")
		first <- run
	}()
	time.Sleep(repo2WriterSettle + 12*time.Second)
	if run := start(db, KindFull); run.OK || !strings.Contains(run.Error, "the unfinished backup") {
		t.Fatalf("%+v", run)
	} else {
		t.Log(run.Error)
	}
	<-first
	_ = load.Process.Kill()
	out := in(`pgbackrest --stanza=it --repo=2 --output=text --verbose --log-level-console=off verify`)
	if strings.Contains(out, "status: error") || strings.Contains(out, "invalid: 1") {
		t.Fatal(out)
	}
	t.Log(out, "\n", in(`pgbackrest --stanza=it --repo=2 repo-ls backup/it`))
}
