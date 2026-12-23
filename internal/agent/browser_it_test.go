package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/scram"
)

// Opt-in: PGFORGE_IT_DOCKER=1 go test ./internal/agent -run BrowserIT
// Runs the database browser against a real TimescaleDB with TLS and password
// sign-in, as on a node. PGFORGE_IT_IMAGE picks another image.

const (
	browserIT     = "pgforge-it-browser"
	browserITPort = 5599
)

type browserExec struct{ OSExec }

func (x browserExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return x.ExecInput(ctx, nil, name, args...)
}

func (x browserExec) ExecInput(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	out := []string{}
	for i, a := range args {
		if a == "postgres" && i > 0 && args[i-1] != "-u" && !slices.Contains(out, browserIT) {
			out = append(out, "-e", "PGPORT="+strconv.Itoa(browserITPort), browserIT)
			continue
		}
		out = append(out, a)
	}
	return x.OSExec.ExecInput(ctx, in, name, out...)
}

func startBrowserIT(t *testing.T) (*Ops, BrowseLogin) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	image := os.Getenv("PGFORGE_IT_IMAGE")
	if image == "" {
		image = "timescale/timescaledb:latest-pg18"
	}
	_ = exec.Command("docker", "rm", "-f", browserIT).Run()
	script := `apk add openssl >/dev/null 2>&1; cat > /docker-entrypoint-initdb.d/zz.sh <<'X'
printf 'local all postgres trust\nlocal all all scram-sha-256\nhostssl all all 127.0.0.1/32 scram-sha-256\n' > "$PGDATA/pg_hba.conf"
cp /tls/c.pem /tls/k.pem "$PGDATA/"; chmod 600 "$PGDATA/k.pem"
X
exec docker-entrypoint.sh postgres -c shared_preload_libraries=timescaledb -c port=` + strconv.Itoa(browserITPort) + ` -c ssl=on -c ssl_cert_file=c.pem -c ssl_key_file=k.pem`
	tls := t.TempDir()
	if out, err := exec.Command("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", tls+"/k.pem", "-out", tls+"/c.pem", "-days", "2", "-subj", "/CN=pg-node1").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	_ = os.Chmod(tls, 0o755)
	_ = os.Chmod(tls+"/k.pem", 0o644)
	// ssl starts only after initdb wrote the files, so initdb runs without it.
	script = strings.Replace(script, "exec docker-entrypoint.sh", "docker_ssl=1 exec docker-entrypoint.sh", 1)
	if out, err := exec.Command("docker", "run", "-d", "--name", browserIT, "--network", "host", "-v", tls+":/tls:ro", "-u", "root", "-e", "POSTGRES_PASSWORD=x",
		"--entrypoint", "sh", image, "-c", strings.NewReplacer("-c ssl=on -c ssl_cert_file=c.pem -c ssl_key_file=k.pem", "", "docker_ssl=1 ", "").Replace(script)).CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", browserIT).Run() })
	o := &Ops{X: browserExec{}}
	ctx := context.Background()
	for i := 0; ; i++ {
		// The socket answers during initdb too; the hba file is the last step.
		out, err := o.psqlInput(ctx, "postgres", "ALTER SYSTEM SET ssl_cert_file = 'c.pem';\nALTER SYSTEM SET ssl_key_file = 'k.pem';\nALTER SYSTEM SET ssl = on;\nSELECT pg_reload_conf();\nSELECT count(*) FROM pg_hba_file_rules;")
		if err == nil && strings.HasSuffix(strings.TrimSpace(out), "3") {
			break
		}
		if i > 80 {
			logs, _ := exec.Command("docker", "logs", "--tail", "20", browserIT).CombinedOutput()
			t.Fatalf("postgres did not start: %v %s", err, logs)
		}
		time.Sleep(500 * time.Millisecond)
	}
	time.Sleep(time.Second)
	pw := "browser-test-password"
	v, _ := scram.Verifier(pw)
	for range 2 { // twice: it is refreshed while the controller runs
		if err := o.BrowseRoles(ctx, BrowseRoles{Read: v, Write: v}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.psqlInput(ctx, "postgres", "CREATE ROLE app LOGIN;\nCREATE ROLE report LOGIN;\nCREATE DATABASE shop OWNER app;"); err != nil {
		t.Fatal(err)
	}
	if err := o.BrowseRoles(ctx, BrowseRoles{Read: v, Write: v}); err != nil {
		t.Fatal(err)
	}
	if _, err := o.psqlInput(ctx, "shop", inPublic+`CREATE EXTENSION IF NOT EXISTS timescaledb;
SET ROLE app;
CREATE TABLE customers (id serial PRIMARY KEY, name text NOT NULL, meta json, "Odd ""Col" int);
INSERT INTO customers (name, meta) SELECT 'c' || g, '{"a": 1}' FROM generate_series(1, 1000) g;
CREATE TABLE m (time timestamptz NOT NULL, dev int, v float);
SELECT create_hypertable('m', 'time');
INSERT INTO m SELECT now() - g * interval '1 min', g % 10, g FROM generate_series(1, 50000) g;
ALTER TABLE m SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev');
CREATE VIEW v AS SELECT id FROM customers;
ANALYZE;`); err != nil {
		t.Fatal(err)
	}
	return o, BrowseLogin{Port: browserITPort, Password: pw, Database: "shop"}
}

func TestBrowserIT(t *testing.T) {
	o, l := startBrowserIT(t)
	ctx := context.Background()
	query := func(sql string, write bool) (*BrowseResult, error) {
		return o.Query(ctx, BrowseQuery{Login: l, SQL: sql, Write: write, MaxRows: 100, TimeoutSec: 5})
	}

	t.Run("read-only cannot write", func(t *testing.T) {
		for _, sql := range []string{
			"INSERT INTO customers (name) VALUES ('x')",
			"CREATE TEMP TABLE x (i int)",
			"SELECT lo_create(0)",
			"SELECT nextval('customers_id_seq')",
			"DO $$ BEGIN SET TRANSACTION READ WRITE; PERFORM lo_create(0); END $$",
			"SELECT set_config('transaction_read_only', 'off', false), lo_create(0)",
			"SELECT 1; DELETE FROM customers",
			"COMMIT; DELETE FROM customers",
			"COMMIT",
			"RESET SESSION AUTHORIZATION; DELETE FROM customers",
			"SET ROLE postgres",
			"SET ROLE app",
			"SELECT pg_read_file('/etc/passwd')",
			"COPY (SELECT 1) TO PROGRAM 'id'",
			"SELECT compress_chunk(c) FROM show_chunks('m') c",
			"SELECT drop_chunks('m', older_than => interval '1 day')",
		} {
			if r, err := query(sql, false); err == nil {
				t.Errorf("%s: ran: %+v", sql, r)
			} else {
				t.Logf("%s: %v", sql, err)
			}
		}
		r, err := query("RESET ROLE", false)
		if err != nil {
			t.Fatal(err)
		}
		if r, err = query("SELECT current_user, session_user, (SELECT count(*) FROM customers)", false); err != nil || *r.Rows[0][0] != BrowseReadRole || *r.Rows[0][1] != BrowseReadRole || *r.Rows[0][2] != "1000" {
			t.Fatalf("%v %+v", err, r)
		}
	})

	t.Run("limits", func(t *testing.T) {
		start := time.Now()
		r, err := query("SELECT a.id, repeat('x', 100000) FROM customers a, customers b, customers c", false)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Truncated || len(r.Rows) == 0 || len(r.Rows) > 100 || len(r.Cut) == 0 || time.Since(start) > 4*time.Second {
			t.Fatalf("%v rows=%d %s", err, len(r.Rows), time.Since(start))
		}
		if _, err := query("SELECT pg_sleep(30)", false); err == nil || !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("time limit: %v", err)
		}
		if _, err := query("DO $$ BEGIN PERFORM set_config('statement_timeout', '0', false); PERFORM pg_sleep(30); END $$", false); err == nil || !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("time limit switched off: %v", err)
		}
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, _ = o.Query(cctx, BrowseQuery{Login: l, SQL: "SELECT pg_sleep(60), 'left-behind'", MaxRows: 1, TimeoutSec: 60})
		time.Sleep(time.Second)
		out, err := o.psql(ctx, "postgres", "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pgforge-browser' AND state = 'active'")
		if err != nil || strings.TrimSpace(out) != "0" {
			t.Fatalf("a stopped query still runs: %v %q", err, out)
		}
	})

	t.Run("write", func(t *testing.T) {
		if r, err := query("UPDATE customers SET name = 'new' WHERE id <= 3", true); err != nil || r.Affected != 3 || r.Command != "UPDATE 3" {
			t.Fatalf("%v %+v", err, r)
		}
		if _, err := query("-- note\n CREATE TABLE made (id int)", true); err != nil {
			t.Fatal(err)
		}
		r, err := query("SELECT tableowner FROM pg_tables WHERE tablename = 'made'", false)
		if err != nil || *r.Rows[0][0] != "app" {
			t.Fatalf("owner: %v %+v", err, r)
		}
		for _, sql := range []string{"SET ROLE postgres", "CREATE ROLE x SUPERUSER", "COPY customers TO PROGRAM 'id'", "UPDATE customers SET name = 'a'; DROP TABLE customers", "ALTER ROLE postgres PASSWORD 'x'"} {
			if _, err := query(sql, true); err == nil {
				t.Errorf("%s: ran", sql)
			}
		}
		if _, err := query("ROLLBACK", true); err == nil {
			t.Error("ROLLBACK accepted")
		}
	})

	t.Run("superuser owner is not joined", func(t *testing.T) {
		out, err := o.psql(ctx, "postgres", "SELECT pg_has_role('"+BrowseWriteRole+"', 'postgres', 'MEMBER'), pg_has_role('"+BrowseWriteRole+"', 'app', 'MEMBER'), pg_has_role('"+BrowseReadRole+"', 'app', 'MEMBER')")
		if err != nil || strings.TrimSpace(out) != "f|t|f" {
			t.Fatalf("%v %q", err, out)
		}
	})

	t.Run("rows and edit", func(t *testing.T) {
		q := BrowseRows{Login: l, Schema: "public", Table: "customers", Sort: "id", Limit: 10, Filters: []BrowseFilter{{"name", "contains", "C1"}, {"id", ">", "10"}}}
		r, err := o.Rows(ctx, q)
		if err != nil || len(r.Rows) != 10 || !r.Truncated || *r.Rows[0][0] != "11" || r.Columns[0].Type != "integer" {
			t.Fatalf("%v %+v", err, r)
		}
		s := func(v string) *string { return &v }
		edit := func(c ...BrowseChange) error {
			_, err := o.Edit(ctx, BrowseEdit{Login: l, Schema: "public", Table: "customers", Changes: c})
			return err
		}
		up := BrowseChange{Action: "update", Key: map[string]string{"id": "11"}, Old: map[string]*string{"name": s("c11"), "meta": s(`{"a": 1}`)}, Values: map[string]*string{"name": s("edited"), "meta": nil, `Odd "Col`: s("7")}}
		if err := edit(up); err != nil {
			t.Fatal(err)
		}
		if err := edit(BrowseChange{Action: "delete", Key: map[string]string{"id": "12"}}, up); err == nil || !strings.Contains(err.Error(), "Nothing was saved") {
			t.Fatalf("stale edit: %v", err)
		}
		if r, _ := query("SELECT count(*) FROM customers WHERE id = 12", false); *r.Rows[0][0] != "1" {
			t.Fatal("the first change of a failed batch was kept")
		}
		if err := edit(BrowseChange{Action: "insert", Values: map[string]*string{"name": s("added")}}, BrowseChange{Action: "delete", Key: map[string]string{"id": "12"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := o.Rows(ctx, BrowseRows{Login: l, Schema: "public", Table: "m", Sort: "time", Desc: true, Limit: 100}); err != nil {
			t.Fatal(err)
		}
	})

	read := func(what, table string, out any) {
		t.Helper()
		raw, err := o.Browse(ctx, BrowseRead{Login: l, What: what, Schema: "public", Table: table})
		if err != nil {
			t.Fatal(what, table, err)
		}
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatal(err, string(raw))
		}
	}
	type index struct {
		Name       string
		Valid      bool
		Constraint *string
	}
	type table struct {
		Owner, Kind string
		Rows        int64
		Options     []string
		Indexes     []index
		Columns     []struct{ Name string }
		Grants      []struct {
			Role       string
			Privileges []string
		}
		Hypertable *struct {
			Interval   string `json:"chunk_interval"`
			Chunks     int
			Compressed int    `json:"compressed_chunks"`
			SegmentBy  string `json:"segment_by"`
		}
	}
	type chunk struct {
		Schema, Name     string
		Compressed, Open bool
		Size             int64 `json:"size_bytes"`
	}
	run := func(op TableOp) error {
		t.Helper()
		op.Database, op.Schema = "shop", "public"
		r, err := o.StartTableOp(ctx, op)
		for err == nil && r.Running {
			time.Sleep(200 * time.Millisecond)
			r, err = o.TableOpRun(r.ID)
		}
		if err == nil && r.Error != "" {
			err = &opFailed{r.Error}
		}
		return err
	}
	must := func(op TableOp) {
		t.Helper()
		if err := run(op); err != nil {
			t.Fatalf("%s: %v", op.Op, err)
		}
	}

	t.Run("catalog", func(t *testing.T) {
		var dbs []struct{ Name string }
		read("databases", "", &dbs)
		var tree struct {
			Timescaledb bool
			Relations   []struct {
				Name       string
				Hypertable bool
				Rows, Size int64
			}
		}
		read("tree", "", &tree)
		if len(dbs) != 2 || !tree.Timescaledb || len(tree.Relations) != 4 {
			t.Fatalf("%+v %+v", dbs, tree)
		}
		for _, r := range tree.Relations {
			if r.Hypertable != (r.Name == "m") {
				t.Errorf("%+v", r)
			}
			t.Logf("%+v", r)
		}
		var v table
		read("table", "v", &v)
		if v.Kind != "v" {
			t.Errorf("%+v", v)
		}
	})

	t.Run("access and report", func(t *testing.T) {
		type rights struct {
			Usage, Future           bool
			Owns, Read, Write, Some int
		}
		look := func(role string) rights {
			t.Helper()
			var a struct {
				Schemas []struct {
					Name   string
					Tables int
				}
				Roles []struct {
					Name    string
					Schemas map[string]rights
				}
			}
			read("access", "", &a)
			for _, r := range a.Roles {
				if r.Name == role {
					return r.Schemas["public"]
				}
			}
			t.Fatalf("no role %s in %+v", role, a)
			return rights{}
		}
		set := func(role, level string) error {
			run, err := o.StartSchemaAccess(ctx, SchemaAccess{Database: "shop", Schema: "public", Role: role, Level: level})
			if err == nil && run.Error != "" {
				err = errors.New(run.Error)
			}
			return err
		}
		if _, err := o.psqlInput(ctx, "shop", "CREATE ROLE clerk LOGIN; CREATE ROLE boss SUPERUSER;"); err != nil {
			t.Fatal(err)
		}
		all := look("app").Owns
		if r := look("clerk"); all < 3 || r.Read != 0 || r.Some != 0 {
			t.Fatalf("before: %d %+v", all, r)
		}
		for _, level := range []string{"write", "read"} {
			if err := set("clerk", level); err != nil {
				t.Fatal(err)
			}
			want := rights{Usage: true, Future: true, Read: all}
			if level == "write" {
				want.Write, want.Some = all, all
			}
			if r := look("clerk"); r != want {
				t.Errorf("%s: %+v, want %+v", level, r, want)
			}
		}
		// A table made later, by the owner, is included.
		out, err := o.psqlInput(ctx, "shop", inPublic+"SET ROLE app; CREATE TABLE later (a int); SELECT has_table_privilege('clerk', 'later', 'SELECT'), has_table_privilege('clerk', 'later', 'INSERT'); DROP TABLE later;")
		if err != nil || strings.TrimSpace(out) != "t|f" {
			t.Errorf("a later table: %q %v", out, err)
		}
		if err := set("clerk", "none"); err != nil {
			t.Fatal(err)
		}
		if r := look("clerk"); r.Read != 0 || r.Some != 0 || r.Future {
			t.Errorf("none: %+v", r)
		}
		if err := set("boss", "read"); err == nil {
			t.Error("a superuser got grants")
		}
		if err := set("app", "none"); err == nil || !strings.Contains(err.Error(), "owns tables") {
			t.Errorf("the owner lost its own rights: %v", err)
		}
		if err := set("pgforge_browse_read", "write"); err == nil {
			t.Error("a role of PGForge was changed")
		}
		if _, err := o.psqlInput(ctx, "shop", inPublic+"CREATE TABLE dup (a int PRIMARY KEY, b int); INSERT INTO dup SELECT i, i FROM generate_series(1, 100000) i; CREATE INDEX dup_b ON dup (b); CREATE INDEX dup_b2 ON dup (b); CREATE INDEX dup_bd ON dup (b DESC); CREATE TABLE nokey (a int);"); err != nil {
			t.Fatal(err)
		}
		var rep struct {
			Unused    []struct{ Name string }  `json:"unused_indexes"`
			Duplicate []struct{ Name string }  `json:"duplicate_indexes"`
			NoKey     []struct{ Table string } `json:"no_key"`
		}
		read("report", "", &rep)
		if len(rep.Duplicate) != 1 || rep.Duplicate[0].Name != "dup_b2" || len(rep.Unused) != 3 || !slices.ContainsFunc(rep.NoKey, func(x struct{ Table string }) bool { return x.Table == "public.nokey" }) {
			t.Errorf("%+v", rep)
		}
		if _, err := o.psqlInput(ctx, "shop", inPublic+"DROP TABLE dup, nokey; DROP OWNED BY clerk; DROP ROLE clerk, boss;"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("table operations", func(t *testing.T) {
		var chunks []chunk
		read("chunks", "m", &chunks)
		if len(chunks) < 5 || chunks[0].Compressed || !chunks[len(chunks)-1].Open || chunks[0].Size == 0 {
			t.Fatalf("%+v", chunks)
		}
		c := TableOp{Table: "m", Op: "compress_chunk", ChunkIn: chunks[0].Schema, Chunk: chunks[0].Name}
		must(c)
		var m table
		read("table", "m", &m)
		if m.Hypertable == nil || m.Hypertable.Compressed != 1 || m.Hypertable.SegmentBy != "dev" {
			t.Fatalf("%+v", m.Hypertable)
		}
		c.Op = "decompress_chunk"
		must(c)
		if err := run(TableOp{Table: "m", Op: "compress_chunk", ChunkIn: "public", Chunk: "customers"}); err == nil {
			t.Error("compressed something that is not a chunk")
		}
		must(TableOp{Table: "m", Op: "set_chunk_interval", Interval: "1 day"})
		must(TableOp{Table: "m", Op: "create_index", Columns: []IndexColumn{{"dev", false}, {"time", true}}})
		must(TableOp{Table: "m", Op: "drop_index", Index: "m_dev_time_idx"})
		must(TableOp{Table: "m", Op: "grant", Role: "report", Privileges: []string{"SELECT"}})
		read("table", "m", &m)
		if m.Hypertable.Interval != "1 day" || m.Grants[len(m.Grants)-1].Role != "report" {
			t.Fatalf("%+v %+v", m.Hypertable, m.Grants)
		}

		five := "5"
		must(TableOp{Table: "customers", Op: "create_index", Columns: []IndexColumn{{"name", false}}})
		must(TableOp{Table: "customers", Op: "reindex", Index: "customers_name_idx"})
		must(TableOp{Table: "customers", Op: "rename_index", Index: "customers_name_idx", NewName: "by name"})
		must(TableOp{Table: "customers", Op: "set_options", Options: map[string]*string{"autovacuum_vacuum_threshold": &five, "fillfactor": nil}})
		must(TableOp{Table: "customers", Op: "comment", Comment: "it's ours"})
		must(TableOp{Table: "customers", Op: "vacuum"})
		var cu table
		read("table", "customers", &cu)
		if cu.Owner != "app" || len(cu.Options) != 1 || !slices.ContainsFunc(cu.Indexes, func(i index) bool { return i.Name == "by name" && i.Valid }) {
			t.Fatalf("%+v", cu)
		}
		// Names repeat, so the unique index fails and must leave nothing behind.
		// A build waits for an old transaction instead of giving up.
		old := exec.Command("docker", "exec", browserIT, "psql", "-U", "postgres", "-p", strconv.Itoa(browserITPort), "-d", "shop", "-c", "BEGIN; SELECT count(*) FROM customers; SELECT pg_sleep(8); COMMIT;")
		if err := old.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		must(TableOp{Table: "customers", Op: "reindex", Index: "customers_pkey"})
		_ = old.Wait()
		if err := run(TableOp{Table: "customers", Op: "comment", Comment: convertMark + " x"}); err == nil {
			t.Error("a comment turned the table into an old copy")
		}
		if err := run(TableOp{Table: "customers", Op: "create_index", NewName: "uq", Unique: true, Columns: []IndexColumn{{"name", false}}}); err == nil || !strings.Contains(err.Error(), "duplicated") {
			t.Fatalf("unique: %v", err)
		}
		read("table", "customers", &cu)
		if slices.ContainsFunc(cu.Indexes, func(i index) bool { return i.Name == "uq" }) {
			t.Error("an invalid index was left behind")
		}
		if err := run(TableOp{Table: "customers", Op: "drop_index", Index: "customers_pkey"}); err == nil {
			t.Error("dropped the primary key")
		}
		must(TableOp{Table: "customers", Op: "drop_index", Index: "by name"})
		must(TableOp{Table: "made", Op: "rename_table", NewName: "Renamed One"})
		must(TableOp{Table: "Renamed One", Op: "set_owner", Role: "report"})
		must(TableOp{Table: "Renamed One", Op: "revoke", Role: "PUBLIC", Privileges: []string{"SELECT"}})
		read("table", "Renamed One", &cu)
		if cu.Owner != "report" {
			t.Fatalf("%+v", cu)
		}
	})
}

type opFailed struct{ msg string }

func (e *opFailed) Error() string { return e.msg }
