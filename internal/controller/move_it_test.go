package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/scram"
	"github.com/nos486/pgforge/internal/spec"
)

// TestMoveLive moves a database between two real PostgreSQL servers behind a
// real PgBouncer while clients write, and back. It needs root, PostgreSQL in
// PGFORGE_IT_PGBIN (its bin directory), pgbouncer and openssl, writes under
// /app/pgbouncer-entry, and puts a fake docker command first in the PATH.
// Everything listens on 127.0.1.x and 127.0.2.x.

type moveLab struct {
	t   *testing.T
	dir string
	mu  sync.Mutex
	pid map[string]*exec.Cmd
}

func (l *moveLab) sh(script string) string {
	l.t.Helper()
	cmd := exec.Command("bash", "-ec", script)
	cmd.Dir = l.dir
	cmd.Env = append(os.Environ(), "PATH="+os.Getenv("PGFORGE_IT_PGBIN")+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		l.t.Fatalf("%s\n%v: %s", script, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (l *moveLab) sql(server, db, q string) string {
	l.t.Helper()
	return l.sh("psql -X -q -A -t -v ON_ERROR_STOP=1 -U postgres -h " + l.dir + "/" + server + " -d " + db + " <<'EOSQL'\n" + q + "\nEOSQL")
}

// start runs a server until the test ends; a second start replaces it.
func (l *moveLab) start(name string, args ...string) {
	l.t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if c := l.pid[name]; c != nil {
		_ = c.Process.Signal(os.Interrupt)
		_, _ = c.Process.Wait()
	}
	log, _ := os.OpenFile(filepath.Join(l.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	c := exec.Command("setpriv", append([]string{"--reuid=postgres", "--regid=postgres", "--clear-groups"}, args...)...)
	c.Stdout, c.Stderr, c.Dir, c.Env = log, log, "/", append(os.Environ(), "HOME="+l.dir)
	if err := c.Start(); err != nil {
		l.t.Fatal(err)
	}
	l.pid[name] = c
	l.t.Cleanup(func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.pid[name] == c {
			_ = c.Process.Signal(os.Interrupt)
			_, _ = c.Process.Wait()
		}
	})
}

// fakeDocker runs "docker exec" on one of the two servers.
const fakeDocker = `#!/bin/bash
SOCK=%s
[ "$1" = exec ] || exit 0; shift
export PGHOST=$SOCK PGUSER=postgres
while [[ "$1" == -* ]]; do
  case "$1" in
    -e) if [[ "$2" == *=* ]]; then [[ "$2" == PGHOST=* ]] || export "$2"; fi; shift 2;;
    -u) shift 2;;
    *) shift;;
  esac
done
shift
a=(); for x in "$@"; do a+=("${x//\/var\/run\/postgresql/$SOCK}"); done
exec "${a[@]}"
`

// labExec runs an agent's commands on its own server.
type labExec struct{ docker string }

func (x labExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return x.ExecInput(ctx, nil, name, args...)
}

func (x labExec) ExecInput(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	if name == "docker" {
		name = x.docker
	}
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = bytes.NewReader(in)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(errb.String()))
	}
	return out.String(), nil
}

// labPatroni accepts everything; the lab has no Patroni.
type labPatroni struct{ *livePG }

func (labPatroni) PatchConfig(context.Context, string, map[string]any) error { return nil }

var _ moveNode = labNode{}

// labNode is a server of the lab: rollouts do nothing except for the pooler
// of the shared address, everything about databases is real.
type labNode struct {
	liveNode
	*agent.Ops
	lab *moveLab
	lb  bool
}

func (n labNode) Apply(ctx context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	if !n.lb {
		return []agent.FileResult{}, nil
	}
	var keep []agent.FileSpec
	for _, f := range r.Files {
		if strings.HasPrefix(f.Path, "/app/"+spec.EntryProject+"/") && !strings.Contains(f.Path, "/certs/") {
			b, err := render.ResolveSecrets(f.Content, r.Secrets)
			if err != nil {
				return nil, err
			}
			// The paths of the container.
			f.Content = bytes.ReplaceAll(b, []byte("/etc/pgbouncer/"), []byte("/app/"+spec.EntryProject+"/config/"))
			keep = append(keep, f)
		}
	}
	res, err := (&agent.Files{Root: "/", Allowed: "/app/", History: n.lab.dir + "/history", Keep: 1}).Apply(keep)
	n.lab.sh("chown -R postgres /app/" + spec.EntryProject)
	return res, err
}

// EntryPause works on lb-a. The other load balancer is not there.
func (n labNode) EntryPause(ctx context.Context, r agent.EntryPauseRequest) error {
	if !n.lb {
		return nil
	}
	return n.Ops.EntryPause(ctx, r)
}
func (n labNode) RestartContainer(_ context.Context, name string) error {
	if n.lb && name == spec.EntryProject {
		n.lab.start("entry", "pgbouncer", "/app/"+spec.EntryProject+"/config/pgbouncer.ini")
		time.Sleep(300 * time.Millisecond)
	}
	return nil
}
func (n labNode) ReloadEntry(context.Context) error {
	n.lab.mu.Lock()
	defer n.lab.mu.Unlock()
	return exec.Command("kill", "-HUP", fmt.Sprint(n.lab.pid["entry"].Process.Pid)).Run()
}
func (labNode) ApplyFirewall(context.Context, int) error                        { return nil }
func (labNode) ConfirmFirewall(context.Context) error                           { return nil }
func (labNode) ComposeUp(context.Context, string, bool) error                   { return nil }
func (labNode) Pull(context.Context, []string) error                            { return nil }
func (labNode) ReloadHAProxy(context.Context) error                             { return nil }
func (labNode) ReloadPgBouncer(context.Context) error                           { return nil }
func (labNode) ReloadMonitoring(context.Context) error                          { return nil }
func (labNode) ResetAutoConf(context.Context) error                             { return nil }
func (labNode) ApplyDBRole(context.Context, []agent.DBRoleChange) error         { return nil }
func (n labNode) DBRoleSettings(context.Context) ([]agent.DBRoleSetting, error) { return nil, nil }
func (n labNode) Hashes(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (n labNode) PGSettings(ctx context.Context, names []string) (*agent.PGSettings, error) {
	return n.liveNode.PGSettings(ctx, names)
}
func (n labNode) Facts(context.Context) (agent.Facts, error) {
	return agent.Facts{Addresses: []string{"127.0.1.100", "127.0.2.100"}}, nil
}
func (n labNode) Sandbox(ctx context.Context, r agent.SandboxRequest) (*agent.SandboxResult, error) {
	return n.liveNode.Sandbox(ctx, r)
}
func (n labNode) BackupRun(ctx context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	return n.liveNode.BackupRun(ctx, r)
}
func (n labNode) BackupStatus(ctx context.Context) (*agent.BackupState, error) {
	return n.liveNode.BackupStatus(ctx)
}
func (n labNode) BackupInfo(ctx context.Context) (json.RawMessage, error) {
	return n.liveNode.BackupInfo(ctx)
}
func (n labNode) MigrationCopyStart(_ context.Context, r agent.MigrationCopyRequest) error {
	return n.Ops.MigrationCopyStart(r)
}
func (n labNode) ApplyObjects(ctx context.Context, ops []agent.ObjectOp) error {
	_, err := n.Ops.ApplyObjects(ctx, agent.ObjectsRequest{Ops: ops})
	return err
}

func TestMoveLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_PGBIN") == "" {
		t.Skip("PGFORGE_IT_PGBIN is not set")
	}
	dir, err := os.MkdirTemp("/tmp", "pgforge-move")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !t.Failed() {
			os.RemoveAll(dir)
		} else {
			t.Log("kept", dir)
		}
	})
	lab := &moveLab{t: t, dir: dir, pid: map[string]*exec.Cmd{}}
	_ = os.Chmod(dir, 0o755)
	const entry = "/app/" + spec.EntryProject + "/config"
	lab.sh(`openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=lab-ca -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes -subj /CN=lab -keyout server.key -out server.csr
printf 'subjectAltName=IP:127.0.1.21,IP:127.0.1.100,IP:127.0.2.100' > ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out server.crt
mkdir -p ` + entry + `/certs && cp server.crt server.key ca.crt ` + entry + `/certs/
chown postgres server.key && chmod 600 server.key && chown -R postgres /app/` + spec.EntryProject)
	t.Cleanup(func() { os.RemoveAll("/app/" + spec.EntryProject) })

	text, _ := os.ReadFile("../../examples/standard.yaml")
	specs := map[string]string{}
	for i, name := range []string{"main", "second"} {
		n := fmt.Sprintf("127.0.%d.", i+1)
		s := strings.NewReplacer("name: main", "name: "+name, "10.10.0.5,", "127.0.1.5,", "10.10.0.", n, "10.50.0.100", n+"100").Replace(string(text))
		specs[name] = s
		bin := filepath.Join(dir, "bin-"+name)
		_ = os.Mkdir(bin, 0o755)
		if err := os.WriteFile(filepath.Join(bin, "docker"), fmt.Appendf(nil, fakeDocker, dir+"/"+name), 0o755); err != nil {
			t.Fatal(err)
		}
		lab.sh(fmt.Sprintf(`install -d -o postgres -m 755 %[1]s
setpriv --reuid=postgres --regid=postgres --clear-groups env PATH="$PATH" initdb -D %[1]s/data -A trust >/dev/null
printf 'local all all trust\nhostssl all all 127.0.0.0/8 scram-sha-256\n' > %[1]s/data/pg_hba.conf
cat >> %[1]s/data/postgresql.conf <<X
listen_addresses='%[2]s11,%[2]s12,%[2]s13'
unix_socket_directories='%[3]s/%[1]s'
wal_level=logical
ssl=on
ssl_cert_file='%[3]s/server.crt'
ssl_key_file='%[3]s/server.key'
X`, name, n, dir))
		lab.start("pg-"+name, os.Getenv("PGFORGE_IT_PGBIN")+"/postgres", "-D", dir+"/"+name+"/data")
		lab.sh("for i in $(seq 50); do pg_isready -q -h " + dir + "/" + name + " && exit 0; sleep .2; done; exit 1")
		lab.sql(name, "postgres", `CREATE ROLE pgbouncer_auth LOGIN PASSWORD 'pa'; CREATE ROLE pgforge_monitor LOGIN;
CREATE SCHEMA pgforge;
CREATE FUNCTION pgforge.user_lookup(i_username text, OUT usename text, OUT passwd text) RETURNS record LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $$ SELECT rolname, rolpassword FROM pg_authid WHERE rolname = i_username AND rolcanlogin $$;
REVOKE ALL ON FUNCTION pgforge.user_lookup(text) FROM PUBLIC;
GRANT USAGE ON SCHEMA pgforge TO pgbouncer_auth; GRANT EXECUTE ON FUNCTION pgforge.user_lookup(text) TO pgbouncer_auth;`)
		// The cluster's own PgBouncer, on the virtual IP in place of HAProxy.
		_ = os.WriteFile(dir+"/"+name+".ini", fmt.Appendf(nil, `[databases]
* = host=%[1]s/%[2]s auth_user=pgbouncer_auth auth_dbname=postgres
[pgbouncer]
listen_addr=%[3]s100
listen_port=5432
unix_socket_dir=
auth_type=scram-sha-256
auth_file=%[1]s/users.txt
auth_query=SELECT usename, passwd FROM pgforge.user_lookup($1)
pool_mode=transaction
client_tls_sslmode=require
client_tls_cert_file=%[1]s/server.crt
client_tls_key_file=%[1]s/server.key
max_prepared_statements=100
`, dir, name, n), 0o644)
		_ = os.WriteFile(dir+"/users.txt", []byte("\"pgbouncer_auth\" \"pa\"\n"), 0o644)
		lab.start("pgb-"+name, "pgbouncer", dir+"/"+name+".ini")
	}

	verifier, _ := scram.Verifier("app-pw")
	lab.sql("main", "postgres", `CREATE ROLE readers NOLOGIN; CREATE ROLE app LOGIN PASSWORD '`+verifier+`' IN ROLE readers; ALTER ROLE app SET work_mem = '7MB'; CREATE ROLE stranger LOGIN;
CREATE DATABASE shop OWNER app; ALTER DATABASE shop SET search_path = "$user", public, extra; ALTER ROLE app IN DATABASE shop SET statement_timeout = '1min';
REVOKE CONNECT ON DATABASE shop FROM PUBLIC; GRANT CONNECT ON DATABASE shop TO readers;`)
	lab.sql("main", "shop", `CREATE SCHEMA extra AUTHORIZATION app; SET ROLE app;
CREATE TABLE extra.customer (id int PRIMARY KEY, name text); INSERT INTO extra.customer SELECT g, 'c' || g FROM generate_series(1, 1000) g;
CREATE TABLE extra.orders (id bigserial PRIMARY KEY, customer int REFERENCES extra.customer, pad text); INSERT INTO extra.orders (customer, pad) SELECT 1 + g % 1000, repeat('x', 200) FROM generate_series(1, 400000) g;
CREATE TABLE extra.ledger (worker int, n int, at timestamptz DEFAULT clock_timestamp());
ALTER TABLE extra.customer ENABLE ROW LEVEL SECURITY; ALTER TABLE extra.customer FORCE ROW LEVEL SECURITY; CREATE POLICY p ON extra.customer USING (id > 0);
CREATE MATERIALIZED VIEW extra.totals AS SELECT customer, count(*) FROM extra.orders GROUP BY 1;
GRANT SELECT ON extra.orders TO readers;`)

	ts, s, _, _ := registryServer(t)
	t.Setenv("PATH", dir+"/bin-second:"+os.Getenv("PGFORGE_IT_PGBIN")+":"+os.Getenv("PATH"))
	setTarget := func(name string) { // the engine runs its own docker commands on the target
		t.Setenv("PATH", dir+"/bin-"+name+":"+strings.SplitN(os.Getenv("PATH"), ":", 2)[1])
	}
	s.ApplyOptions = orchestrator.Options{PollInterval: time.Millisecond, DCSSettle: time.Millisecond, SkipFirewall: true}
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = labNode{liveNode{okNode{open}, pg}, &agent.Ops{X: labExec{dir + "/bin-" + c.Name + "/docker"}}, lab, c.Name == "main" && sv.Name == "lb-a"}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: labPatroni{pg}}, nil
	}
	call := func(method, path string, body any, want int) map[string]any {
		t.Helper()
		b, ok := body.([]byte)
		if !ok {
			b, _ = json.Marshal(body)
		}
		resp, out := req(t, method, ts.URL+"/api/v1/clusters/"+path, b, map[string]string{"X-PGForge-Reason": "live test", "If-Match": "0"})
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d %v", method, path, resp.StatusCode, out)
		}
		return out
	}
	job := func(out map[string]any) string {
		t.Helper()
		id := out["job"].(string)
		for {
			j, _ := s.jobs.get(id)
			if !j.Running {
				for _, e := range j.Events {
					if !strings.HasPrefix(j.Kind, "move") {
						break
					}
					t.Logf("  %s %s %s %s %s", e.Time.Format("05.000"), e.Stage, e.Node, e.Status, e.Detail)
				}
				return j.Error
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(specs["main"]), map[string]string{"X-PGForge-Reason": "lab", "If-Match": "1"})
	if resp.StatusCode != 200 {
		t.Fatal(out)
	}
	call("PUT", "second", []byte(specs["second"]), 200)
	call("PUT", "main/entry", map[string]any{"enabled": true, "routes": []any{}}, 200)
	for _, c := range []string{"second", "main"} {
		if e := job(call("POST", c+"/apply", nil, 202)); e != "" {
			t.Fatal(e)
		}
	}

	client := func() (*pgconn.PgConn, error) {
		cfg, _ := pgconn.ParseConfig("")
		cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = "127.0.1.21", spec.EntryPoolPort, "app", "app-pw", "shop"
		cfg.TLSConfig, cfg.Fallbacks, cfg.RuntimeParams = &tls.Config{InsecureSkipVerify: true}, nil, map[string]string{} //nolint:gosec // lab
		return pgconn.ConnectConfig(context.Background(), cfg)
	}
	var (
		stop           atomic.Bool
		wrote, slowest atomic.Int64
		wg             sync.WaitGroup
	)
	for w := range 8 {
		c, err := client()
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			defer c.Close(context.Background())
			for i := 0; !stop.Load(); i++ {
				at := time.Now()
				res, err := c.Exec(context.Background(), fmt.Sprintf("BEGIN; INSERT INTO extra.ledger (worker, n) VALUES (%d, %d); INSERT INTO extra.orders (customer, pad) VALUES (%d, 'new'); COMMIT", w, i, 1+i%1000)).ReadAll()
				_ = res
				if err != nil {
					t.Errorf("client %d: %v", w, err)
					return
				}
				wrote.Add(1)
				if d := time.Since(at).Milliseconds(); d > slowest.Load() {
					slowest.Store(d)
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	defer func() { stop.Store(true); wg.Wait() }()

	copied := func() {
		t.Helper()
		var last any
		for range 250 {
			m := call("GET", "main/moves", nil, 200)["moves"].([]any)[0].(map[string]any)
			if m["error"] != nil {
				t.Fatal(m["error"])
			}
			last = m["copy"]
			if c, _ := m["copy"].(map[string]any); c != nil && c["phase"] == "following" {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("the copy does not end: %v", last)
	}
	move := func(from, to string) {
		t.Helper()
		t.Logf("== %s to %s", from, to)
		setTarget(to)
		chk := call("POST", "main/moves/check", map[string]any{"database": "shop", "to": to}, 200)
		t.Log(stringify(chk))
		if e := job(call("POST", "main/moves", map[string]any{"database": "shop", "to": to}, 202)); e != "" {
			t.Fatal(e)
		}
		copied()
		slowest.Store(0)
		if e := job(call("POST", "main/moves/shop", map[string]any{"action": "switch"}, 202)); e != "" {
			t.Fatal(e)
		}
		time.Sleep(time.Second)
		t.Logf("longest wait of a client: %d ms", slowest.Load())
		if v := lab.sql(from, "postgres", "SELECT datallowconn FROM pg_database WHERE datname = 'shop'"); v != "f" {
			t.Errorf("the old copy is open: %s", v)
		}
		if v := lab.sql(from, "postgres", "SELECT count(*) FROM pg_roles WHERE rolname = 'pgforge_move'") + lab.sql(from, "postgres", "SELECT count(*) FROM pg_replication_slots"); v != "00" {
			t.Errorf("left on the source: %s", v)
		}
	}

	// A long transaction makes the first attempt go back.
	setTarget("second")
	if e := job(call("POST", "main/moves", map[string]any{"database": "shop", "to": "second"}, 202)); e != "" {
		t.Fatal(e)
	}
	copied()
	long, err := client()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := long.Exec(context.Background(), "BEGIN; SELECT count(*) FROM extra.customer").ReadAll(); err != nil {
		t.Fatal(err)
	}
	before := wrote.Load()
	if e := job(call("POST", "main/moves/shop", map[string]any{"action": "switch", "wait_seconds": 2}, 202)); !strings.Contains(e, "still open") {
		t.Fatalf("a switch over an open transaction: %q", e)
	}
	_ = long.Close(context.Background())
	time.Sleep(time.Second)
	if wrote.Load() == before {
		t.Fatal("the application does not work after going back")
	}

	// The controller stops in the middle of a switch. The next one opens the
	// old database again.
	ctx := context.Background()
	all, _ := s.moves(ctx, "main")
	all["shop"].Phase = moveSwitch
	if err := s.putMove(ctx, "main", "shop", all["shop"]); err != nil {
		t.Fatal(err)
	}
	conn, _ := s.Connect(func() *spec.Cluster { c, _ := s.loadSpec(ctx, "main"); return c }())
	lb, db := conn.Nodes["lb-a"].(moveNode), conn.Nodes["pg-node1"].(moveNode)
	if err := lb.EntryPause(ctx, agent.EntryPauseRequest{Database: "shop", Action: "pause"}); err != nil {
		t.Fatal(err)
	}
	if err := db.MoveSource(ctx, agent.MoveSourceRequest{Database: "shop", Action: "lock"}); err != nil {
		t.Fatal(err)
	}
	before = wrote.Load()
	last := all["shop"].Job
	s.resumeMoves(ctx)
	for all["shop"].Job == last {
		time.Sleep(10 * time.Millisecond)
		all, _ = s.moves(ctx, "main")
	}
	if e := job(map[string]any{"job": all["shop"].Job}); !strings.Contains(e, "restarted") {
		t.Fatalf("the interrupted switch: %q", e)
	}
	time.Sleep(time.Second)
	if wrote.Load() == before {
		t.Fatal("the application does not work after the controller came back")
	}

	if e := job(call("POST", "main/moves/shop", map[string]any{"action": "cancel"}, 202)); e != "" {
		t.Fatal(e)
	}
	if v := lab.sql("second", "postgres", "SELECT count(*) FROM pg_database WHERE datname = 'shop'") + lab.sql("second", "postgres", "SELECT count(*) FROM pg_roles WHERE rolname IN ('app', 'readers')"); v != "00" {
		t.Errorf("left on the target after cancel: %s", v)
	}

	move("main", "second")
	if c, _ := s.loadSpec(context.Background(), "main"); len(c.Entry.Routes) != 1 || c.Network.MoveReaders != nil {
		t.Errorf("main after the move: %+v %v", c.Entry.Routes, c.Network.MoveReaders)
	}
	if v := lab.sql("second", "shop", "SELECT string_agg(s::text, ';' ORDER BY s::text) FROM (SELECT unnest(setconfig) s FROM pg_db_role_setting) x") + " " +
		lab.sql("second", "postgres", "SELECT datacl FROM pg_database WHERE datname = 'shop'"); v != `search_path="$user", public, extra;statement_timeout=1min;work_mem=7MB {app=CTc/app,=T/app,readers=c/app}` {
		t.Errorf("settings: %s", v)
	}
	call("POST", "main/moves/shop", map[string]any{"action": "drop_old", "confirm": "nope"}, 400)
	call("POST", "main/moves/shop", map[string]any{"action": "drop_old", "confirm": "shop"}, 409) // no backup from after the move
	if e := job(call("POST", "main/moves/shop", map[string]any{"action": "drop_old", "confirm": "shop", "without_backup": true}, 202)); e != "" {
		t.Fatal(e)
	}
	move("second", "main")
	stop.Store(true)
	wg.Wait()
	if v := lab.sql("main", "shop", "SELECT count(*) FROM extra.ledger") + " " + lab.sql("main", "shop", "SELECT count(*) - 400000 FROM extra.orders"); v != fmt.Sprintf("%[1]d %[1]d", wrote.Load()) {
		t.Errorf("the clients committed %d rows, the database has %s", wrote.Load(), v)
	}

	// Session pooling: the clients are disconnected, and new ones wait.
	if err := lb.EntryPause(ctx, agent.EntryPauseRequest{Database: "shop", Action: "pause", Kill: true}); err != nil {
		t.Fatal(err)
	}
	got := make(chan error, 1)
	go func() {
		c, err := client()
		if err == nil {
			_, err = c.Exec(ctx, "SELECT 1").ReadAll()
			_ = c.Close(ctx)
		}
		got <- err
	}()
	select {
	case err := <-got:
		t.Errorf("a client did not wait: %v", err)
	case <-time.After(time.Second):
	}
	if err := lb.EntryPause(ctx, agent.EntryPauseRequest{Database: "shop", Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if err := <-got; err != nil {
		t.Errorf("a client that waited: %v", err)
	}
	if c, _ := s.loadSpec(context.Background(), "second"); c.Network.EntrySources != nil || c.Network.MoveReaders != nil {
		t.Errorf("second after the way back: %v %v", c.Network.EntrySources, c.Network.MoveReaders)
	}
}
