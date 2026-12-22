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
)

// TestTimelineLive goes back to a point before an earlier restore, with the
// real pgBackRest and PostgreSQL. It needs Docker, root and an image with both
// programs in PGFORGE_IT_PGBR_IMAGE, and uses /app/pgbackrest-tl on this machine.
func TestTimelineLive(t *testing.T) {
	image := os.Getenv("PGFORGE_IT_PGBR_IMAGE")
	if image == "" {
		t.Skip("PGFORGE_IT_PGBR_IMAGE is not set")
	}
	b := &Backup{X: OSExec{}, Root: t.TempDir(), Instance: "tl"}
	p := &PITR{B: b}
	dir := b.dir()
	sh := func(script string) string {
		t.Helper()
		out, err := exec.Command("sh", "-ec", script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	clean := func() {
		sh("docker rm -f " + b.project() + " " + b.own(pitrContainer) + " >/dev/null 2>&1; rm -rf " + dir)
	}
	sh("rm -rf " + dir)
	t.Cleanup(clean)
	sh("mkdir -p " + dir + "/config/certs " + dir + "/data/repo")
	job, _ := json.Marshal(render.BackupJobSpec{Stanza: "it", Image: image, PGBin: "/usr/lib/postgresql/18/bin", RepoPath: "/var/lib/pgbackrest/repo"})
	jobFile := b.path(render.BackupJobFile("tl"))
	if err := os.MkdirAll(filepath.Dir(jobFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jobFile, job, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dir, b.path(dir)); err != nil {
		t.Fatal(err)
	}
	conf := "[global]\nrepo1-path=/var/lib/pgbackrest/repo\nrepo1-cipher-type=aes-256-cbc\nrepo1-cipher-pass=secret\nlog-path=/tmp\nstart-fast=y\nrepo1-retention-full=9\n[it]\n"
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
		out, err := exec.Command("docker", "exec", b.project(), "bash", "-ec", `PATH=/usr/lib/postgresql/18/bin:$PATH; D=/tmp/pg/pgdata
q() { psql -h /tmp -U postgres -X -At -v ON_ERROR_STOP=1 -c "$1"; }
sw() { q "select pg_switch_wal()" >/dev/null; sleep 1.5; }
up() { pg_ctl -D $D -w -l /tmp/pg.log start >/dev/null; until [ "$(q 'select pg_is_in_recovery()' 2>/dev/null)" = f ]; do sleep .2; done; }
`+script).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", script, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	undo := "pgforge_before_pitr_"
	in(`mkdir /tmp/pg; initdb -D $D -U postgres --auth=trust -k >/dev/null
cat >> $D/postgresql.conf <<C
listen_addresses=''
unix_socket_directories='/tmp'
archive_mode=on
archive_command='pgbackrest --stanza=it archive-push %p'
C
up; pgbackrest --stanza=it stanza-create; q "create table t(v text)"; q "create table big as select g id, 0 n from generate_series(1,200000) g"
pgbackrest --stanza=it --type=full backup; sleep 2
q "insert into t values ('a')"; q "select pg_create_restore_point('user_point')"; sw; sleep 1
q "insert into t values ('b')"; q "update big set n = 1"; pgbackrest --stanza=it --type=incr backup; sleep 2`)
	afterB := time.Now().UTC()
	time.Sleep(2 * time.Second)
	in(`q "insert into t values ('c')"; sleep 1`)
	undo += time.Now().UTC().Format("20060102_150405")
	in(`q "select pg_create_restore_point('` + undo + `')"; sw; pg_ctl -D $D -w stop >/dev/null; sleep 1
pgbackrest --stanza=it --delta --type=name --target=user_point --target-action=promote --set=$(pgbackrest --stanza=it --output=json info | grep -o '"label":"[0-9]*-[0-9]*F"' | head -1 | cut -d'"' -f4) restore
up; q "insert into t values ('d')"; q "update big set n = 2 where id % 2 = 0"; sw`)
	// The first backup of the new timeline is an incremental one, on top of a
	// backup that was left behind: this is what the replicas are restored from
	// after an in-place restore.
	in(`pgbackrest --stanza=it --type=incr backup`)
	var info []infoStanza
	raw, err := b.InfoRepo(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	incr := info[0].Backup[len(info[0].Backup)-1].Label
	if !strings.HasSuffix(incr, "I") {
		t.Fatalf("the backup after the restore is %s, want an incremental one", incr)
	}
	in(`pgbackrest --stanza=it --type=full backup; q "insert into t values ('e')"; sw`)
	if got := in(`q "select string_agg(v, '' order by v) from t"`); got != "ade" {
		t.Fatalf("after the first restore: %s", got)
	}
	for _, c := range []struct {
		target   PITRTarget
		timeline int
		rows     string
	}{
		{PITRTarget{Type: TargetLatest, Set: incr}, 0, "ade"},
		{PITRTarget{Type: TargetName, Name: undo}, 1, "abc"},
		{PITRTarget{Type: TargetTime, Time: afterB.Format(time.RFC3339)}, 1, "ab"},
		{PITRTarget{Type: TargetLatest}, 0, "ade"},
	} {
		chk, err := p.Check(context.Background(), c.target, time.Now())
		if err != nil || !chk.OK || chk.Target.Timeline != c.timeline {
			t.Fatalf("%s: %v %+v", c.target, err, chk)
		}
		run, err := p.StartSide(PITRSideRequest{Target: chk.Target, Set: chk.Backup.Label})
		if err != nil {
			t.Fatal(err)
		}
		for run.Status == PITRRunning {
			time.Sleep(200 * time.Millisecond)
			run = p.SideStatus()
		}
		if run.Status != PITRReady {
			t.Fatalf("%s: %s\n%s", c.target, run.Error, run.Log)
		}
		got := sh("docker exec " + run.Container + " /usr/lib/postgresql/18/bin/psql -h /restore -U postgres -p " + "5499" + ` -Atc "select string_agg(v, '' order by v) from t"`)
		if got != c.rows {
			t.Fatalf("%s: rows %s, want %s", c.target, got, c.rows)
		}
		if c.target.Type == TargetLatest {
			const q = "select count(*), sum(n), sum(id::bigint * n) from big"
			got := sh("docker exec " + run.Container + " /usr/lib/postgresql/18/bin/psql -h /restore -U postgres -p 5499 -Atc '" + q + "'")
			if want := in(`q "` + q + `"`); got != want {
				t.Fatalf("%s from %s: %s, want %s", c.target, chk.Backup.Label, got, want)
			}
		}
		t.Logf("%s from %s: rows %s", chk.Target, chk.Backup.Label, got)
		if err := p.DropSide(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	gap, ok, err := archiveGapNow(p)
	if err != nil || !ok || gap.Missing != 0 {
		t.Fatalf("%+v %v %v", gap, ok, err)
	}
}

func archiveGapNow(p *PITR) (ArchiveGap, bool, error) {
	raw, err := p.B.InfoRepo(context.Background(), 0)
	if err != nil {
		return ArchiveGap{}, false, err
	}
	var info []infoStanza
	if err := json.Unmarshal(raw, &info); err != nil {
		return ArchiveGap{}, false, err
	}
	return archiveGap("it", info, time.Now().Add(time.Hour), p.listWAL, p.history(context.Background(), 1, "it"))
}
