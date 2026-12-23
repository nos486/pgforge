package agent

import (
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// itCerts writes a CA (as the agent has it) and a server certificate for 127.0.0.1.
func itCerts(t *testing.T, caPath, dir string) {
	t.Helper()
	write := func(p, typ string, b []byte) {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: b}), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chown(p, 999, 999)
	}
	cert := func(tpl, parent *x509.Certificate, pub *ecdsa.PublicKey, key *ecdsa.PrivateKey) []byte {
		b, err := x509.CreateCertificate(rand.Reader, tpl, parent, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "it-ca"}, NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	srv := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "db"}, NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	write(caPath, "CERTIFICATE", cert(ca, ca, &caKey.PublicKey, caKey))
	write(filepath.Join(dir, "server.crt"), "CERTIFICATE", cert(srv, ca, &key.PublicKey, caKey))
	kb, _ := x509.MarshalECPrivateKey(key)
	write(filepath.Join(dir, "server.key"), "EC PRIVATE KEY", kb)
}

type logicalIT struct {
	l       *Logical
	conn    LogicalConn
	root    string
	primary string
	port    string
	all     []pgcopy.Rel // every table with rows
	// timescale: the image has TimescaleDB, and the database hypertables.
	timescale bool
	db        func(name string) pgcopy.DB
	q         func(db, sql string) string
	sum       func(db, table string) string
	wait, ok  func(*LogicalRun, error) *LogicalRun
}

// The TestLogicalLive tests take, check and restore table and database backups
// for real, over TLS, in Docker:
//
//	PGFORGE_IT_PG_IMAGE=pgforge/postgres:18 go test ./internal/agent -run TestLogicalLive
//
// TimescaleDB and PostGIS are covered when the image has them.
func startLogicalIT(t *testing.T) *logicalIT {
	t.Helper()
	image := os.Getenv("PGFORGE_IT_PG_IMAGE")
	if image == "" {
		t.Skip("set PGFORGE_IT_PG_IMAGE to run table and database backups in Docker")
	}
	// PGFORGE_IT_PORT lets several of these tests run at the same time.
	itLogicalPort := cmp.Or(os.Getenv("PGFORGE_IT_PORT"), "55439")
	port, err := strconv.Atoi(itLogicalPort)
	if err != nil {
		t.Fatal(err)
	}
	logicalContainer = "pgforge-logical-it" + itLogicalPort
	logicalScratch = logicalContainer + "-scratch"
	root := t.TempDir()
	certs := filepath.Join(root, "certs")
	itCerts(t, filepath.Join(root, "app/pgforge-agent/config/certs/ca.crt"), certs)
	primary := "pgforge-it-primary-" + itLogicalPort
	_ = exec.Command("docker", "rm", "-f", primary).Run()
	script := `set -e; B=$(pg_config --bindir); echo secret:pw >/tmp/pw
$B/initdb -D /tmp/d -U postgres --pwfile=/tmp/pw --auth-host=scram-sha-256 --encoding=UTF8 --locale=C.UTF-8 >/dev/null
printf "local all all trust\nhostssl all,replication all 127.0.0.1/32 scram-sha-256\n" > /tmp/d/pg_hba.conf
P=pg_stat_statements; [ -e $($B/pg_config --pkglibdir)/timescaledb.so ] && P=timescaledb,pg_stat_statements
exec $B/postgres -D /tmp/d -c listen_addresses=127.0.0.1 -c port=` + itLogicalPort + ` -c unix_socket_directories=/tmp -c shared_preload_libraries=$P \
 -c ssl=on -c ssl_cert_file=/certs/server.crt -c ssl_key_file=/certs/server.key -c fsync=off -c TimeZone=Asia/Tehran -c max_locks_per_transaction=512`
	if out, err := exec.Command("docker", "run", "-d", "--name", primary, "--network", "host", "--user", "999:999", "-v", certs+":/certs:ro", image, "bash", "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", primary).Run()
	})
	ctx := context.Background()
	at := func(db string) pgcopy.DB {
		return pgcopy.DB{Name: db, Tool: func(ctx context.Context, db, program string, args ...string) *exec.Cmd {
			return exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", "-e", "PGHOST=127.0.0.1", "-e", "PGPORT=" + itLogicalPort, "-e", "PGSSLMODE=require", "-e", "PGPASSWORD=secret:pw", "-e", "PGUSER=postgres", "-e", "PGDATABASE=" + db, primary, program}, args...)...)
		}}
	}
	try := func(db, sql string) (string, error) { return at(db).Query(ctx, sql) }
	q := func(db, sql string) string {
		t.Helper()
		out, err := try(db, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return out
	}
	for i := 0; ; i++ {
		if _, err := try("postgres", "SELECT 1;"); err == nil {
			break
		} else if i > 100 {
			logs, _ := exec.Command("docker", "logs", primary).CombinedOutput()
			t.Fatalf("%v: %s", err, logs)
		}
		time.Sleep(200 * time.Millisecond)
	}
	has := func(ext string) bool {
		return q("postgres", "SELECT count(*) FROM pg_available_extensions WHERE name = '"+ext+"';") == "1"
	}
	timescale, postgis := has("timescaledb"), has("postgis")
	t.Logf("timescaledb %v, postgis %v", timescale, postgis)

	q("postgres", `CREATE ROLE app LOGIN; CREATE ROLE reader; `)
	q("postgres", `CREATE DATABASE shop OWNER app;`)
	q("postgres", `ALTER DATABASE shop SET work_mem = '7MB'; ALTER DATABASE shop SET search_path = "$user", public; ALTER ROLE app IN DATABASE shop SET statement_timeout = '5min'; REVOKE CONNECT ON DATABASE shop FROM PUBLIC; GRANT CONNECT ON DATABASE shop TO reader; ALTER DATABASE shop CONNECTION LIMIT 77;`)
	q("shop", `CREATE TYPE public.state AS ENUM ('new', 'paid');
CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN NEW.v := NEW.v; RETURN NEW; END';
CREATE TABLE public.customers (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text NOT NULL, at timestamptz DEFAULT now());
CREATE TABLE public.orders (id bigserial PRIMARY KEY, customer bigint REFERENCES public.customers(id), st public.state, v numeric, note text, doubled numeric GENERATED ALWAYS AS (v * 2) STORED);
CREATE INDEX "orders by note" ON public.orders (note); CREATE TRIGGER touch BEFORE UPDATE ON public.orders FOR EACH ROW EXECUTE FUNCTION public.touch();
GRANT SELECT ON public.orders TO reader; ALTER TABLE public.orders OWNER TO app;
CREATE SCHEMA "od d"; CREATE TABLE "od d"."we ird" (a int, "b c" text); INSERT INTO "od d"."we ird" VALUES (1, E'x\ty\nz\\');
INSERT INTO public.customers(name) SELECT 'c' || g FROM generate_series(1, 200) g;
INSERT INTO public.orders(customer, st, v, note) SELECT 1 + g % 200, 'paid', g / 7.0, repeat('n', g % 50) FROM generate_series(1, 20000) g;
CREATE VIEW public.names AS SELECT name FROM public.customers;
CREATE MATERIALIZED VIEW public.totals AS SELECT customer, sum(v) FROM public.orders GROUP BY 1;
SELECT lo_from_bytea(4242, 'large object');`)
	all := []pgcopy.Rel{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "customers"}, {Schema: "od d", Name: "*"}}
	if postgis {
		q("shop", `CREATE EXTENSION postgis SCHEMA public; CREATE TABLE public.places (id int PRIMARY KEY, g public.geometry(Point, 4326)); CREATE INDEX ON public.places USING gist (g);
INSERT INTO public.places SELECT g, public.ST_SetSRID(public.ST_MakePoint(51 + g / 1000.0, 35), 4326) FROM generate_series(1, 500) g;`)
		all = append(all, pgcopy.Rel{Schema: "public", Name: "places"})
	}
	if timescale {
		q("shop", `CREATE EXTENSION timescaledb SCHEMA public;`)
		q("shop", `CREATE TABLE public.metrics (time timestamptz NOT NULL, dev int NOT NULL, val float8, PRIMARY KEY (time, dev));
SELECT public.create_hypertable('public.metrics', 'time', chunk_time_interval => interval '1 day', create_default_indexes => false);
CREATE TABLE public.plainm (LIKE public.metrics INCLUDING ALL);
SELECT public.create_hypertable('public.plainm', 'time', chunk_time_interval => interval '7 days', create_default_indexes => false);
ALTER TABLE public.metrics SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev', timescaledb.compress_orderby = 'time DESC');
INSERT INTO public.metrics SELECT '2026-01-01 00:00+00'::timestamptz + g * interval '10 min', d, g * 0.1 FROM generate_series(0, 1500) g, generate_series(1, 4) d;
INSERT INTO public.plainm SELECT * FROM public.metrics;
SELECT count(public.compress_chunk(c)) FROM public.show_chunks('public.metrics', older_than => '2026-01-06 00:00+00'::timestamptz) c;
ALTER TABLE public.plainm OWNER TO app;
SELECT public.add_retention_policy('public.plainm', interval '20 years');`)
		q("shop", `CREATE MATERIALIZED VIEW public.daily WITH (timescaledb.continuous) AS SELECT public.time_bucket(interval '1 day', time) AS d, dev, avg(val) AS a FROM public.metrics GROUP BY 1, 2 WITH NO DATA;`)
		q("shop", `CALL public.refresh_continuous_aggregate('public.daily', NULL, NULL);`)
		all = append(all, pgcopy.Rel{Schema: "public", Name: "metrics"}, pgcopy.Rel{Schema: "public", Name: "plainm"})
	}

	l := &Logical{B: &Backup{X: OSExec{}, Root: root}}
	// Catalog talks to the cluster's container on this server.
	l.Docker = func(ctx context.Context, args ...string) *exec.Cmd {
		a := slices.Clone(args)
		if i := slices.Index(a, "PGHOST=/var/run/postgresql"); i > 0 {
			a[i] = "PGHOST=/tmp"
			a[slices.Index(a, "-u")+1] = "999"
			a[slices.Index(a[i:], "postgres")+i] = primary
			a = slices.Insert(a, 1, "-e", "PGUSER=postgres", "-e", "PGPORT="+itLogicalPort)
		}
		return exec.CommandContext(ctx, "docker", a...)
	}
	conn := LogicalConn{Hosts: []string{"127.0.0.1"}, Port: port, Password: "secret:pw", Image: image, Cipher: "stored key"}
	wait := func(run *LogicalRun, err error) *LogicalRun {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		t0 := time.Now()
		for time.Since(t0) < 3*time.Minute {
			if r := l.Status(time.Now()).Run; r.Status != PITRRunning {
				t.Logf("%s %s: %s in %s %s %v %v %s", r.Kind, r.Level, r.Status, time.Since(t0).Round(100*time.Millisecond), r.Error, r.Log, r.Warnings, r.Result)
				return r
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("timeout")
		return nil
	}
	ok := func(run *LogicalRun, err error) *LogicalRun {
		t.Helper()
		r := wait(run, err)
		if r.Status != PITRDone {
			t.Fatal(r.Error)
		}
		return r
	}

	sum := func(db, table string) string {
		return q(db, "SELECT count(*) || ':' || coalesce(sum(hashtextextended(t::text, 0)), 0) FROM "+table+" t;")
	}
	return &logicalIT{l: l, conn: conn, root: root, primary: primary, port: itLogicalPort, all: all, timescale: timescale, db: at, q: q, sum: sum, wait: wait, ok: ok}
}

func TestLogicalLiveTables(t *testing.T) {
	x := startLogicalIT(t)
	l, conn, timescale, q, sum, wait, ok := x.l, x.conn, x.timescale, x.q, x.sum, x.wait, x.ok
	all, root := x.all, x.root
	cat, err := l.Catalog(t.Context(), "shop")
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]CatalogTable{}
	for _, x := range cat.Tables {
		found[x.Schema+"."+x.Name] = x
	}
	if len(cat.Databases) != 2 || len(found) != len(all) || found["public.orders"].Bytes == 0 || (timescale && (!found["public.metrics"].Hypertable || found["public.metrics"].Bytes == 0)) {
		t.Fatalf("%+v", cat)
	}
	if _, err := l.Catalog(t.Context(), "nope"); err == nil {
		t.Fatal("catalog of an unknown database")
	}
	tb := ok(l.StartBackup(LogicalBackupRequest{Conn: conn, Level: LevelTable, Database: "shop", Tables: all}, "test"))
	m, err := l.readManifest(tb.ID)
	if err != nil {
		t.Fatal(err)
	}
	if m.Test == nil || !m.Test.OK || m.Test.Tested != m.Test.Total || m.Rows < 20201 || len(m.Tables) != len(all) {
		t.Fatalf("%+v", m.summary())
	}
	raw, _ := os.ReadFile(filepath.Join(l.dir(tb.ID), "schema.dump"))
	if !strings.HasPrefix(string(raw), sealMagic) {
		t.Fatal("the definitions are not encrypted")
	}
	second := ok(l.StartBackup(LogicalBackupRequest{Conn: conn, Level: LevelTable, Database: "shop", Tables: all, TestLimitGB: -1}, "test"))
	if m2, _ := l.readManifest(second.ID); m2.NewBytes > m2.StoredBytes/2 || m2.StoredBytes == 0 {
		t.Fatalf("unchanged pieces were stored again: %+v", m2.summary())
	}
	orders := sum("shop", "public.orders")

	// Restore a copy: the live table is untouched.
	q("shop", "UPDATE public.orders SET note = 'broken' WHERE id <= 100; DELETE FROM public.orders WHERE id > 19000;")
	broken := sum("shop", "public.orders")
	ok(l.StartRestore(LogicalRestoreRequest{Conn: conn, ID: tb.ID, Mode: RestoreCopy}))
	schema := q("shop", "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'public_restored_%';")
	if got := sum("shop", schema+".orders"); got != orders || sum("shop", "public.orders") != broken {
		t.Fatalf("copy %s, want %s", got, orders)
	}
	if n := q("shop", "SELECT count(*) FROM pg_indexes WHERE schemaname = '"+schema+"' AND tablename = 'orders';"); n != "2" {
		t.Fatalf("%s indexes on the copy", n)
	}
	if timescale {
		if n := q("shop", "SELECT count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks WHERE hypertable_schema = '"+schema+"' AND hypertable_name = 'metrics';"); n != "5" {
			t.Fatalf("%s compressed chunks in the copy", n)
		}
		// The chunks are made before the load, with the bounds of the original.
		bounds := func(schema string) string {
			return q("shop", "SELECT string_agg(range_start || '-' || range_end, ',' ORDER BY range_start) FROM timescaledb_information.chunks WHERE hypertable_schema = '"+schema+"' AND hypertable_name = 'metrics';")
		}
		if a, b := bounds(schema), bounds("public"); a != b {
			t.Fatalf("chunks %s, want %s", a, b)
		}
		for _, h := range m.Tables {
			if h.Hyper == nil {
				continue
			}
			if len(h.Slices) != len(h.Pieces) {
				t.Fatalf("%s: %d chunk bounds for %d pieces", h.Rel, len(h.Slices), len(h.Pieces))
			}
			// Into an empty copy of the table, to see that TimescaleDB takes them.
			q("shop", "CREATE TABLE public.bounds (LIKE "+h.SQL()+" INCLUDING ALL); "+strings.Join(h.Hyper.CreateSQL("public", pgcopy.Rel{Schema: "public", Name: "bounds"}), ";")+";")
			(&op{l: l}).makeChunks(t.Context(), x.db("shop"), pgcopy.Rel{Schema: "public", Name: "bounds"}, h.Slices)
			if n := q("shop", "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'bounds';"); n != strconv.Itoa(len(h.Slices)) {
				t.Fatalf("%s: %s of %d chunks made before the load", h.Rel, n, len(h.Slices))
			}
			q("shop", "DROP TABLE public.bounds;")
		}
	}
	q("shop", `SET client_min_messages = error; DROP SCHEMA "`+schema+`" CASCADE;`)

	// Replace: orders is used by a materialized view.
	one := []pgcopy.Rel{{Schema: "public", Name: "orders"}}
	r := wait(l.StartRestore(LogicalRestoreRequest{Conn: conn, ID: tb.ID, Mode: RestoreReplace, Tables: one}))
	if r.Status != PITRFailed || !strings.Contains(r.Error, "totals") || sum("shop", "public.orders") != broken {
		t.Fatalf("%+v", r)
	}
	ok(l.StartRestore(LogicalRestoreRequest{Conn: conn, ID: tb.ID, Mode: RestoreReplace, Tables: one, Overwrite: true}))
	if got := sum("shop", "public.orders"); got != orders {
		t.Fatalf("overwritten %s, want %s", got, orders)
	}
	// Rows that would lose their customer stop the replacement of customers.
	q("shop", "INSERT INTO public.customers(name) VALUES ('later'); INSERT INTO public.orders(customer, v) VALUES (201, 1);")
	r = wait(l.StartRestore(LogicalRestoreRequest{Conn: conn, ID: tb.ID, Mode: RestoreReplace, Tables: []pgcopy.Rel{{Schema: "public", Name: "customers"}}, Overwrite: true}))
	if r.Status != PITRFailed || !strings.Contains(r.Error, "does not have") || q("shop", "SELECT count(*) FROM public.customers;") != "201" {
		t.Fatalf("%+v", r)
	}
	q("shop", `SET client_min_messages = error; SELECT 1; DO $$ DECLARE s text; BEGIN FOR s IN SELECT nspname FROM pg_namespace WHERE nspname LIKE '%restored%' LOOP EXECUTE format('DROP SCHEMA %I CASCADE', s); END LOOP; END $$;`)

	// Swap both when nothing else uses them, and bring back a dropped table.
	q("shop", `DROP MATERIALIZED VIEW public.totals; DROP VIEW public.names; DROP TABLE "od d"."we ird";`)
	sel := []pgcopy.Rel{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "customers"}, {Schema: "od d", Name: "we ird"}}
	if timescale {
		q("shop", "DELETE FROM public.plainm WHERE dev = 1;")
		sel = append(sel, pgcopy.Rel{Schema: "public", Name: "plainm"})
	}
	r = ok(l.StartRestore(LogicalRestoreRequest{Conn: conn, ID: tb.ID, Mode: RestoreReplace, Tables: sel}))
	if !strings.Contains(r.Result, "_before_") || len(r.Warnings) > 0 || sum("shop", "public.orders") != orders || q("shop", `SELECT count(*) FROM "od d"."we ird";`) != "1" {
		t.Fatalf("%+v", r)
	}
	if n := q("shop", "SELECT count(*) || '/' || count(*) FILTER (WHERE convalidated) FROM pg_constraint WHERE conrelid = 'public.orders'::regclass AND contype = 'f' AND confrelid = 'public.customers'::regclass;"); n != "1/1" {
		t.Fatalf("foreign key: %s", n)
	}
	if n := q("shop", "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'public.orders'::regclass AND NOT tgisinternal;"); n != "1" {
		t.Fatalf("triggers: %s", n)
	}
	if n := q("shop", "SELECT nextval('public.orders_id_seq') > 20001;"); n != "t" {
		t.Fatal("a sequence number would be used twice")
	}
	if n := q("shop", "SELECT has_table_privilege('reader', 'public.orders', 'SELECT') AND tableowner = 'app' FROM pg_tables WHERE tablename = 'orders' AND schemaname = 'public';"); n != "t" {
		t.Fatal("owner or grants lost")
	}
	if timescale {
		if n := q("shop", "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_schema = 'public' AND hypertable_name = 'plainm' AND proc_name = 'policy_retention';"); n != "1" {
			t.Fatalf("retention policies: %s", n)
		}
		if n := q("shop", "SELECT count(*) FROM public.plainm;"); n != "6004" {
			t.Fatal(n)
		}
	}
	q("shop", `SET client_min_messages = error; DO $$ DECLARE s text; BEGIN FOR s IN SELECT nspname FROM pg_namespace WHERE nspname LIKE '%before%' LOOP EXECUTE format('DROP SCHEMA %I CASCADE', s); END LOOP; END $$;`)

	// Damage and deletion.
	for _, x := range m.Tables {
		if x.Name == "customers" {
			p := l.piecePath(x.Stored[0].SHA256, true)
			b, _ := os.ReadFile(p)
			b[len(b)/2] ^= 1
			_ = os.WriteFile(p, b, 0o600)
		}
	}
	if r := wait(l.StartTest(tb.ID, conn, 0, 0)); r.Status != PITRFailed || !strings.Contains(r.Error, "damaged") {
		t.Fatalf("%+v", r)
	}
	if m, _ := l.readManifest(tb.ID); m.Test.OK || m.Test.Error == "" {
		t.Fatal("the failed test is not recorded")
	}
	for _, id := range []string{tb.ID, second.ID} {
		if err := l.Delete(id); err != nil {
			t.Fatal(err)
		}
	}
	left := 0
	_ = filepath.WalkDir(filepath.Join(root, logicalDir), func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			left++
			t.Log("left:", p)
		}
		return nil
	})
	if left > 0 {
		t.Fatal("files left after deleting every backup")
	}
}

func TestLogicalLiveDatabase(t *testing.T) {
	x := startLogicalIT(t)
	l, conn, timescale, q, sum, wait, ok := x.l, x.conn, x.timescale, x.q, x.sum, x.wait, x.ok
	var last string
	for _, cipher := range []string{"stored key", ""} {
		c := conn
		c.Cipher = cipher
		db := ok(l.StartBackup(LogicalBackupRequest{Conn: c, Level: LevelDatabase, Database: "shop"}, "test"))
		last = db.ID
		dm, _ := l.readManifest(db.ID)
		if dm.Test == nil || !dm.Test.OK || dm.Test.Tested != dm.Test.Total {
			t.Fatalf("%+v", dm.summary())
		}
		want := sum("shop", "public.orders")
		q("shop", "DELETE FROM public.orders WHERE id > 10;")
		ok(l.StartRestore(LogicalRestoreRequest{Conn: c, ID: db.ID, Mode: RestoreCopy, Database: "shop_copy"}))
		if got := sum("shop_copy", "public.orders"); got != want {
			t.Fatalf("copy %s, want %s", got, want)
		}
		if timescale {
			if n := q("shop_copy", "SELECT count(*) FILTER (WHERE scheduled) FROM timescaledb_information.jobs WHERE job_id >= 1000;"); n != "0" {
				t.Fatalf("%s jobs run in the copy", n)
			}
			if a, b := sum("shop_copy", "public.daily"), sum("shop", "public.daily"); a != b {
				t.Fatalf("continuous aggregate %s, want %s", a, b)
			}
			q("shop_copy", "INSERT INTO public.metrics VALUES (now(), 1, 1);")
		}
		q("postgres", "DROP DATABASE shop_copy WITH (FORCE);")
		// Someone is connected while the database is switched.
		busy := exec.Command("docker", "exec", "-e", "PGPASSWORD=secret:pw", x.primary, "psql", "host=127.0.0.1 port="+x.port+" user=postgres dbname=shop", "-c", "SELECT pg_sleep(60)")
		_ = busy.Start()
		ok(l.StartRestore(LogicalRestoreRequest{Conn: c, ID: db.ID, Mode: RestoreReplace}))
		_ = busy.Wait()
		if got := sum("shop", "public.orders"); got != want {
			t.Fatalf("replaced %s, want %s", got, want)
		}
		if n := q("shop", `SELECT current_setting('work_mem') || current_setting('search_path') || (SELECT datconnlimit || pg_get_userbyid(datdba) || has_database_privilege('reader', oid, 'CONNECT') FROM pg_database WHERE datname = 'shop') || (SELECT count(*) FROM pg_db_role_setting s JOIN pg_roles r ON r.oid = setrole WHERE rolname = 'app' AND setdatabase = (SELECT oid FROM pg_database WHERE datname = 'shop')) || (SELECT convert_from(lo_get(4242), 'UTF8'));`); n != `7MB""77appt1large object` && n != `7MB""77apptrue1large object` {
			t.Fatalf("database properties: %s", n)
		}
		before := q("postgres", "SELECT string_agg(datname, ',') FROM pg_database WHERE datname LIKE 'shop_before_%' AND NOT datallowconn;")
		if before == "" {
			t.Fatal("the old database is not kept")
		}
		for _, b := range strings.Split(before, ",") {
			q("postgres", "DROP DATABASE "+b+";")
		}
		if err := l.Delete(db.ID); err != nil {
			t.Fatal(err)
		}
	}

	// Cancel, and nothing else meanwhile.
	if _, err := l.StartBackup(LogicalBackupRequest{Conn: conn, Level: LevelDatabase, Database: "shop"}, "test"); err != nil {
		t.Fatal(err)
	}
	if err := l.Delete(last); err == nil {
		t.Fatal("deleting during an operation")
	}
	time.Sleep(500 * time.Millisecond)
	if err := l.Cancel(); err != nil {
		t.Fatal(err)
	}
	if r := wait(l.Status(time.Now()).Run, nil); r.Status != PITRFailed || r.Error != "cancelled" {
		t.Fatalf("%+v", r)
	}
	if out, _ := exec.Command("docker", "ps", "-aq", "--filter", "name="+logicalContainer).Output(); len(strings.TrimSpace(string(out))) > 0 {
		t.Fatal("containers left behind")
	}
}
