package pgmigrate

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestMigrateSlowReplicaLive copies a compressed hypertable to a server whose
// synchronous replica is behind a link of 20 Mbit/s, and measures how long the
// commits of an application there wait.
func TestMigrateSlowReplicaLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	const db = "slow"
	drop := func() {
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS slow WITH (FORCE);`)
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS slow WITH (FORCE); DROP TABLE IF EXISTS public.app;`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "src", "postgres", `CREATE DATABASE slow;`)
	query(t, "src", db, `CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE TABLE public.m (time timestamptz NOT NULL, dev int NOT NULL, body text);
SELECT create_hypertable('public.m', 'time', chunk_time_interval => interval '1 day');
INSERT INTO public.m SELECT '2026-01-01 00:00+00'::timestamptz + i * interval '3 s', i % 50, repeat(md5(i::text), 16) FROM generate_series(1, 200000) i;
ALTER TABLE public.m SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev');
SELECT count(compress_chunk(c)) FROM show_chunks('public.m') c;`)
	compressed := query(t, "src", db, "SELECT count(*) FROM timescaledb_information.chunks WHERE is_compressed")

	inspect := func(f string) string {
		out, err := exec.Command("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{."+f+"}}{{end}}", "postgres").Output()
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(out))
	}
	l, err := net.Listen("tcp", inspect("Gateway")+":0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	server := inspect("IPAddress") + ":5432"
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", server)
			if err != nil {
				c.Close()
				continue
			}
			pipe := func(to, from net.Conn, perByte time.Duration) {
				defer to.Close()
				for b := make([]byte, 25000); ; {
					n, err := from.Read(b)
					time.Sleep(time.Duration(n) * perByte)
					if _, werr := to.Write(b[:n]); err != nil || werr != nil {
						return
					}
				}
			}
			go pipe(up, c, 0)
			go pipe(c, up, 400*time.Nanosecond)
		}
	}()
	if out, err := exec.Command("docker", "exec", "-u", "postgres", "postgres", "sh", "-c", `rm -rf /tmp/slow; mkdir /tmp/slow; grep -q '^host replication postgres all trust' "$PGDATA/pg_hba.conf" || sed -i '1i host replication postgres all trust' "$PGDATA/pg_hba.conf"`).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	query(t, "postgres", "postgres", "SELECT pg_reload_conf(); CREATE TABLE public.app (n int);")
	recv := exec.Command("docker", "exec", "-u", "postgres", "postgres", "pg_receivewal", "-D", "/tmp/slow", "--synchronous", "-d",
		"host="+inspect("Gateway")+" port="+strconv.Itoa(l.Addr().(*net.TCPAddr).Port)+" user=postgres application_name=slow sslmode=disable")
	if err := recv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		query(t, "postgres", "postgres", "SET synchronous_commit = local; ALTER SYSTEM RESET synchronous_standby_names;")
		query(t, "postgres", "postgres", "SELECT pg_reload_conf();")
		_ = exec.Command("docker", "exec", "postgres", "pkill", "pg_receivewal").Run()
		_ = recv.Process.Kill()
		_ = recv.Wait()
	}()
	query(t, "postgres", "postgres", "ALTER SYSTEM SET synchronous_standby_names = 'slow';")
	query(t, "postgres", "postgres", "SELECT pg_reload_conf();")
	query(t, "postgres", "postgres", "INSERT INTO public.app VALUES (0);")

	e := itEngine(t, db)
	e.Pause = func(context.Context) string { return "" }
	e.SyncLag = func(ctx context.Context) (int64, bool) {
		out, err := e.Admin.Query(ctx, "SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn)), 0)::int8 FROM pg_stat_replication WHERE sync_state = 'sync';")
		n, err2 := strconv.ParseInt(out, 10, 64)
		return n, err == nil && err2 == nil
	}
	began := time.Now()
	cancel, done := itStart(e)
	defer func() { cancel(); <-done }()
	var worst time.Duration
	why := map[string]bool{}
	for {
		at := time.Now()
		query(t, "postgres", "postgres", "INSERT INTO public.app VALUES (1);")
		if d := time.Since(at); d > time.Second {
			worst = max(worst, d)
			t.Logf("%s: a commit took %s", time.Since(began).Round(time.Second), d.Round(100*time.Millisecond))
		}
		s := e.Status()
		if strings.Contains(s.Waiting, "next chunk") {
			why["chunk"] = true
		}
		if s.Phase == PhaseFollowing {
			break
		}
		if !s.Running || time.Since(began) > 8*time.Minute {
			t.Fatalf("%+v", s)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("copied in %s, the longest commit took %s", time.Since(began).Round(time.Second), worst)
	if !why["chunk"] {
		t.Error("the status never said that a chunk waits for the replica")
	}
	if worst > 25*time.Second {
		t.Errorf("a commit waited %s", worst)
	}
	sum := "SET TimeZone = 'UTC'; SELECT count(*), sum(hashtextextended(t::text, 0)) FROM public.m t;"
	if src, dst := query(t, "src", db, sum), query(t, "postgres", db, sum); src != dst {
		t.Errorf("source %s, target %s", src, dst)
	}
	if n := query(t, "postgres", db, "SELECT count(*) FROM timescaledb_information.chunks WHERE is_compressed"); n != compressed {
		t.Errorf("%s compressed chunks, want %s", n, compressed)
	}
}
