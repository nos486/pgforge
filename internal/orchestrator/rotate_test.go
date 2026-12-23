package orchestrator

import (
	"cmp"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// rotWorld extends world with what rotation touches: role passwords on the
// primary, login checks, Patroni reloads with their password, certificates.
type rotWorld struct {
	*world
	mu        sync.Mutex
	passwords []string // "role=<plain>" as set, in order
	live      map[string]string
	loginFail bool
	reloads   []string // "node pw"
	patroniPW string   // password the Patroni members accept
	refuses   int      // times Patroni refuses the new password: it reads the file later
	certs     map[string][]agent.CertInfo
	stopped   string // DB member Patroni reports as stopped
	unhealthy string // DB member whose /health says that PostgreSQL is stopped
	backup    string // kind of the backup the repository reports running
	off       map[string]bool
	offAfter  string           // this server goes off when it should get its files
	patroni   map[string]error // how the connection to a Patroni fails
	health    map[string]int   // what its /health answers, else 200
	idle      map[string]bool  // "server service" whose container does not run
}

func (rw *rotWorld) patroniOf(url string) (string, error) {
	for _, s := range rw.c.Servers {
		if strings.HasPrefix(url, "https://"+s.IP+":8008") {
			return s.Name, rw.patroni[s.Name]
		}
	}
	return "", nil
}

var errDocker = errors.New("docker exec: exit status 1: Error response from daemon: container 3f2a is not running")

func (n rotNode) ReloadPgBouncer(ctx context.Context) error {
	if n.rw.idle[n.name+" pgbouncer"] {
		return errDocker
	}
	return n.fakeNode.ReloadPgBouncer(ctx)
}

func (n rotNode) ReloadHAProxy(ctx context.Context) error {
	if n.rw.idle[n.name+" haproxy"] {
		return errDocker
	}
	return n.fakeNode.ReloadHAProxy(ctx)
}

func (rw *rotWorld) down(name string) error {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.off[name] {
		return errors.New("no route to host")
	}
	return nil
}

func (n rotNode) Facts(ctx context.Context) (agent.Facts, error) {
	if err := n.rw.down(n.name); err != nil {
		return agent.Facts{}, err
	}
	return n.fakeNode.Facts(ctx)
}

// rotNode adds the rotation methods to fakeNode.
type rotNode struct {
	fakeNode
	rw *rotWorld
}

func (n rotNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	n.rw.mu.Lock()
	defer n.rw.mu.Unlock()
	return &agent.BackupState{Running: n.rw.backup, Last: map[string]*agent.BackupRun{}}, nil
}

func (n rotNode) SetServicePassword(_ context.Context, role, verifier string) error {
	if !strings.HasPrefix(verifier, "SCRAM-SHA-256$") {
		return errors.New("not a verifier")
	}
	n.rw.mu.Lock()
	defer n.rw.mu.Unlock()
	n.rw.passwords = append(n.rw.passwords, role)
	n.w.record("alter " + n.name + " " + role)
	return nil
}

func (n rotNode) LoginCheck(_ context.Context, req agent.LoginCheckRequest) error {
	if n.rw.idle[n.name+" postgres"] {
		return errDocker
	}
	n.w.record("login " + n.name + " " + req.User + " " + req.Password)
	if n.rw.loginFail {
		return errors.New("password authentication failed")
	}
	return nil
}

func (n rotNode) Certs(context.Context) ([]agent.CertInfo, error) {
	n.rw.mu.Lock()
	defer n.rw.mu.Unlock()
	return n.rw.certs[n.name], nil
}

// Apply records certificate serials so Certs can report them.
func (n rotNode) Apply(ctx context.Context, req agent.ApplyRequest) ([]agent.FileResult, error) {
	if n.rw.offAfter == n.name {
		n.rw.mu.Lock()
		n.rw.off = map[string]bool{n.name: true}
		n.rw.mu.Unlock()
	}
	if err := n.rw.down(n.name); err != nil {
		return nil, err
	}
	for _, f := range req.Files {
		if serial, err := ca.Serial(f.Content); err == nil {
			n.rw.mu.Lock()
			if n.rw.certs == nil {
				n.rw.certs = map[string][]agent.CertInfo{}
			}
			n.rw.certs[n.name] = append(n.rw.certs[n.name], agent.CertInfo{Path: f.Path, Serial: serial})
			n.rw.mu.Unlock()
		}
	}
	return n.fakeNode.Apply(ctx, req)
}

// rotPatroni accepts reloads with the password the world holds.
type rotPatroni struct {
	rw *rotWorld
	pw string
}

func (p rotPatroni) Cluster(context.Context, string) (*patroni.Cluster, error) {
	var ms []patroni.Member
	for _, s := range p.rw.c.With(spec.RoleDB) {
		m := patroni.Member{Name: s.Name, Role: "replica", State: "streaming"}
		if s.Name == p.rw.primary {
			m.Role, m.State = "leader", "running"
		}
		if s.Name == p.rw.stopped {
			m.State = "stopped"
		}
		ms = append(ms, m)
	}
	return &patroni.Cluster{Members: ms}, nil
}
func (p rotPatroni) Config(context.Context, string) (map[string]any, error)    { return nil, nil }
func (p rotPatroni) PatchConfig(context.Context, string, map[string]any) error { return nil }
func (p rotPatroni) Restart(context.Context, string, bool) error               { return nil }
func (p rotPatroni) Switchover(context.Context, string, string, string) error  { return nil }
func (p rotPatroni) Reinitialize(context.Context, string) error                { return nil }
func (rotPatroni) Node(context.Context, string) (*patroni.Node, error) {
	return &patroni.Node{State: "running"}, nil
}
func (p rotPatroni) Reload(_ context.Context, base string) error {
	p.rw.mu.Lock()
	defer p.rw.mu.Unlock()
	if _, err := p.rw.patroniOf(base); err != nil {
		return err
	}
	if p.pw == "n3w" && p.rw.refuses > 0 {
		p.rw.refuses--
		return errors.New("patroni: HTTP 401: not authenticated")
	}
	if p.rw.patroniPW != "" && p.pw != p.rw.patroniPW {
		return errors.New("patroni: HTTP 401")
	}
	for _, s := range p.rw.c.Servers {
		if strings.HasPrefix(base, "https://"+s.IP+":") {
			p.rw.reloads = append(p.rw.reloads, s.Name+" "+p.pw)
			p.rw.world.record("patroni-reload " + s.Name)
		}
	}
	return nil
}

// Get adds Patroni /health to the world's prober.
func (rw *rotWorld) Get(ctx context.Context, url string) (int, []byte, error) {
	name, err := rw.patroniOf(url)
	if err != nil {
		return 0, nil, err
	}
	if strings.HasSuffix(url, ":8008/health") {
		if name != "" && name == rw.unhealthy {
			return 503, []byte(`{"state":"stopped","role":"uninitialized"}`), nil
		}
		return cmp.Or(rw.health[name], 200), nil, nil
	}
	return rw.world.Get(ctx, url)
}

func newRotWorld(t *testing.T) (*rotWorld, map[string]Node) {
	w := newWorld(t)
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	w.mu.Lock()
	w.log = nil
	w.mu.Unlock()
	rw := &rotWorld{world: w}
	nodes := map[string]Node{}
	for _, s := range w.c.Servers {
		nodes[s.Name] = rotNode{fakeNode{w, s.Name}, rw}
	}
	return rw, nodes
}

func newRotation(t *testing.T, rw *rotWorld, nodes map[string]Node, name string) *SecretRotation {
	m, ok := LookupSecret(name)
	if !ok {
		t.Fatal(name)
	}
	return &SecretRotation{Cluster: rw.c, Nodes: nodes, Probe: rw, Secrets: secretsFor(t, rw.c), Secret: m,
		Old: "s3cret", New: "n3w", Patroni: func(pw string) PatroniAPI { return rotPatroni{rw, pw} },
		Options: Options{PollInterval: time.Millisecond}}
}

func TestRotateReplicationPasswordOrder(t *testing.T) {
	rw, nodes := newRotWorld(t)
	res := newRotation(t, rw, nodes, "pg_replication").Run(context.Background())
	if res.Err != nil {
		t.Fatalf("%v\n%v", res.Err, rw.log)
	}
	primary := rw.primary
	if len(rw.passwords) != 1 || rw.passwords[0] != "replicator" {
		t.Fatalf("passwords %v", rw.passwords)
	}
	alter := rw.index("alter " + primary + " replicator")
	if alter < 0 {
		t.Fatalf("no ALTER ROLE on the primary: %v", rw.log)
	}
	db := rw.c.With(spec.RoleDB)
	for _, s := range db {
		files := rw.index("files " + s.Name)
		reload := rw.index("patroni-reload " + s.Name)
		login := rw.index("login " + s.Name + " replicator n3w")
		if files < alter || reload < files || login < reload {
			t.Errorf("%s: alter %d, files %d, reload %d, login %d", s.Name, alter, files, reload, login)
		}
		if s.Name != primary && reload > rw.index("patroni-reload "+primary) {
			t.Errorf("replica %s reloaded after the primary", s.Name)
		}
		if !strings.Contains(rw.disk[s.Name+patroniYML], "{{ secret:pg_replication }}") {
			t.Errorf("%s: patroni.yml lost its placeholder", s.Name)
		}
	}
	for _, s := range rw.c.Servers {
		if !s.Has(spec.RoleDB) && rw.index("files "+s.Name) >= 0 {
			t.Errorf("%s got files although it holds no replication password", s.Name)
		}
	}
}

func TestRotateRollsBackWhenTheCheckFails(t *testing.T) {
	rw, nodes := newRotWorld(t)
	rw.loginFail = true
	res := newRotation(t, rw, nodes, "pg_monitor").Run(context.Background())
	if res.Err == nil || !res.RolledBack {
		t.Fatalf("want a rolled back failure, got %+v", res)
	}
	if len(rw.passwords) != 2 {
		t.Fatalf("the old password should be set again: %v", rw.passwords)
	}
	// Exporters were recreated and PgBouncer reloaded on the way in and out.
	db := rw.c.With(spec.RoleDB)[0].Name
	n := 0
	for _, l := range rw.log {
		if l == "pgb-reload "+db {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("PgBouncer on %s reloaded %d times, want 2: %v", db, n, rw.log)
	}
}

// A replica that is off does not keep a password from changing; it gets the
// new one later. The Patroni password is the exception.
func TestRotateWithoutAServerThatIsOff(t *testing.T) {
	replica := func(rw *rotWorld) string {
		for _, s := range rw.c.With(spec.RoleDB) {
			if s.Name != rw.primary {
				return s.Name
			}
		}
		return ""
	}
	for name, set := range map[string]func(rw *rotWorld, r string){
		"from the start": func(rw *rotWorld, r string) { rw.off = map[string]bool{r: true} },
		"in the middle":  func(rw *rotWorld, r string) { rw.offAfter = r },
	} {
		t.Run(name, func(t *testing.T) {
			rw, nodes := newRotWorld(t)
			r := replica(rw)
			rw.stopped = r
			set(rw, r)
			res := newRotation(t, rw, nodes, "pg_replication").Run(context.Background())
			if res.Err != nil || len(res.Left) != 1 || res.Left[r].Wait != WaitAgent || len(rw.passwords) != 1 {
				t.Fatalf("%+v %v", res, rw.log)
			}
			if rw.index("login "+rw.primary+" replicator n3w") < 0 || rw.index("login "+r+" replicator n3w") >= 0 {
				t.Fatal(rw.log)
			}
		})
	}

	// Going back leaves it out too, so the rotation does not stay unfinished.
	rw, nodes := newRotWorld(t)
	r := replica(rw)
	rw.off, rw.loginFail = map[string]bool{r: true}, true
	if res := newRotation(t, rw, nodes, "pg_monitor").Run(context.Background()); !res.RolledBack || len(res.Left) != 1 {
		t.Fatalf("%+v", res)
	}

	rw, nodes = newRotWorld(t)
	rw.off = map[string]bool{replica(rw): true}
	if res := newRotation(t, rw, nodes, "patroni_rest").Run(context.Background()); !res.RolledBack || res.Err == nil || len(rw.log) != 0 {
		t.Fatalf("%+v %v", res, rw.log)
	}
	rw, nodes = newRotWorld(t)
	rw.off = map[string]bool{rw.primary: true}
	if res := newRotation(t, rw, nodes, "pg_monitor").Run(context.Background()); !res.RolledBack || res.Err == nil || len(rw.passwords) != 0 {
		t.Fatalf("%+v %v", res, rw.log)
	}
}

// A server left out of an upgrade is back: its agent and Patroni answer, and
// PostgreSQL stays stopped until the server is replaced.
func TestRotateWithStoppedPostgreSQL(t *testing.T) {
	rw, nodes := newRotWorld(t)
	for _, s := range rw.c.With(spec.RoleDB) {
		if s.Name != rw.primary {
			rw.unhealthy = s.Name
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if res := newRotation(t, rw, nodes, "pg_replication").Run(ctx); res.Err != nil {
		t.Fatalf("%v %v", res.Err, rw.log)
	}
	if rw.index("patroni-reload "+rw.unhealthy) < 0 {
		t.Fatal(rw.log)
	}
}

// A replica whose agent answers, but whose PostgreSQL does not run, gets its
// files and holds nothing up.
func TestRotateWithAReplicaThatDoesNotRun(t *testing.T) {
	refused := &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
	for name, x := range map[string]struct {
		set    func(rw *rotWorld, r string)
		secret string
		left   bool
	}{
		"container stopped": {func(rw *rotWorld, r string) {
			rw.stopped, rw.patroni, rw.idle = r, map[string]error{r: refused}, map[string]bool{r + " postgres": true}
		}, "pg_replication", false},
		"container stopped a moment ago": {func(rw *rotWorld, r string) { // Patroni still lists it as streaming
			rw.patroni, rw.idle = map[string]error{r: refused}, map[string]bool{r + " postgres": true}
		}, "pg_replication", false},
		"container stopped, the Patroni password": {func(rw *rotWorld, r string) {
			rw.stopped, rw.patroni = r, map[string]error{r: refused}
		}, "patroni_rest", false},
		"copies the database": {func(rw *rotWorld, r string) {
			rw.stopped, rw.health = r, map[string]int{r: 503}
		}, "pg_replication", false},
		"copies the database, the Patroni password": {func(rw *rotWorld, r string) {
			rw.stopped, rw.health = r, map[string]int{r: 503}
		}, "patroni_rest", false},
		"Patroni hangs": {func(rw *rotWorld, r string) {
			rw.stopped, rw.patroni = r, map[string]error{r: context.DeadlineExceeded}
		}, "pg_replication", true},
		"every service stopped": {func(rw *rotWorld, r string) {
			rw.stopped, rw.patroni = r, map[string]error{r: refused}
			rw.idle = map[string]bool{r + " postgres": true, r + " pgbouncer": true}
		}, "pg_monitor", false},
	} {
		t.Run(name, func(t *testing.T) {
			rw, nodes := newRotWorld(t)
			var r string
			for _, s := range rw.c.With(spec.RoleDB) {
				if s.Name != rw.primary {
					r = s.Name
				}
			}
			x.set(rw, r)
			res := newRotation(t, rw, nodes, x.secret).Run(t.Context())
			if res.Err != nil || (len(res.Left) == 1) != x.left {
				t.Fatalf("%+v\n%s", res, strings.Join(rw.log, "\n"))
			}
			if wrote := rw.index("files "+r) >= 0; wrote == x.left {
				t.Fatalf("files written: %v\n%s", wrote, strings.Join(rw.log, "\n"))
			}
		})
	}

	// The primary is another matter.
	rw, nodes := newRotWorld(t)
	x := newRotation(t, rw, nodes, "pg_replication")
	x.OnEvent = func(e Event) {
		if e.Stage == "password replicator" && e.Status == OK {
			rw.patroni = map[string]error{rw.primary: refused}
		}
	}
	if res := x.Run(t.Context()); res.Err == nil {
		t.Fatalf("%+v", res)
	}

	// HAProxy that is stopped reads its file when it starts too.
	rw, nodes = newRotWorld(t)
	lb := rw.c.With(spec.RoleLB)[0].Name
	rw.idle = map[string]bool{lb + " haproxy": true}
	if res := newRotation(t, rw, nodes, "haproxy_stats").Run(t.Context()); res.Err != nil {
		t.Fatalf("%+v", res)
	}
}

func TestRotatePatroniRESTUsesOldThenNewPassword(t *testing.T) {
	rw, nodes := newRotWorld(t)
	rw.refuses = 2
	x := newRotation(t, rw, nodes, "patroni_rest")
	res := x.Run(context.Background())
	if res.Err != nil {
		t.Fatal(res.Err)
	}
	db := rw.c.With(spec.RoleDB)
	if len(rw.reloads) != 2*len(db) {
		t.Fatalf("reloads %v", rw.reloads)
	}
	for _, s := range db {
		var got []string
		for _, r := range rw.reloads {
			if strings.HasPrefix(r, s.Name+" ") {
				got = append(got, strings.TrimPrefix(r, s.Name+" "))
			}
		}
		if len(got) != 2 || got[0] != "s3cret" || got[1] != "n3w" {
			t.Errorf("%s: reload passwords %v, want the old one, then the new one for the check", s.Name, got)
		}
	}
	if len(rw.passwords) != 0 {
		t.Fatal("no PostgreSQL role for the Patroni REST password")
	}
}

func TestRotateManualSecretRefused(t *testing.T) {
	rw, nodes := newRotWorld(t)
	res := newRotation(t, rw, nodes, "pgbackrest_cipher").Run(context.Background())
	if res.Err == nil || !strings.Contains(res.Err.Error(), "not rotated automatically") {
		t.Fatalf("got %v", res.Err)
	}
	if len(rw.log) != 0 {
		t.Fatalf("touched nodes: %v", rw.log)
	}
}

func TestRotateWithoutPrimaryChangesNothing(t *testing.T) {
	rw, nodes := newRotWorld(t)
	rw.world.primary = "nobody"
	res := newRotation(t, rw, nodes, "pg_superuser").Run(context.Background())
	if res.Err == nil || !res.RolledBack || len(rw.log) != 0 {
		t.Fatalf("got %+v, log %v", res, rw.log)
	}
}

func TestManagedSecretsCoverRenderedSecrets(t *testing.T) {
	w := newWorld(t)
	for n := range secretsFor(t, w.c) {
		if _, ok := LookupSecret(n); !ok {
			t.Errorf("rendered secret %s is not in ManagedSecrets", n)
		}
	}
}

func TestCertReissueOrderAndReloads(t *testing.T) {
	rw, nodes := newRotWorld(t)
	root, err := ca.New("test CA")
	if err != nil {
		t.Fatal(err)
	}
	x := &CertReissue{Cluster: rw.c, Nodes: nodes, Probe: rw, CA: root, Patroni: rotPatroni{rw, ""},
		Options: Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second}}
	if err := x.Run(context.Background()); err != nil {
		t.Fatalf("%v\n%v", err, rw.log)
	}
	primary := rw.primary
	pf := rw.index("files " + primary)
	for _, s := range rw.c.Servers {
		i := rw.index("files " + s.Name)
		if i < 0 {
			t.Fatalf("%s: no certificates written", s.Name)
		}
		if s.Name != primary && i > pf {
			t.Errorf("%s re-issued after the primary", s.Name)
		}
		if s.Has(spec.RoleEtcd) && rw.index("restart "+s.Name+" etcd") < i {
			t.Errorf("%s: etcd not restarted after its new certificate", s.Name)
		}
		if s.Has(spec.RoleDB) {
			if rw.index("patroni-reload "+s.Name) < i || rw.index("pgb-reload "+s.Name) < i || rw.index("restart "+s.Name+" pgbackrest-server") < i {
				t.Errorf("%s: missing reload after the new certificates: %v", s.Name, rw.log)
			}
		}
		if s.Has(spec.RoleRepo) && rw.index("restart "+s.Name+" pgbackrest") < i {
			t.Errorf("%s: pgBackRest not restarted", s.Name)
		}
		if s.Has(spec.RoleLB) && rw.index("reload "+s.Name) < i {
			t.Errorf("%s: HAProxy not reloaded", s.Name)
		}
		for _, c := range rw.certs[s.Name] {
			if strings.HasSuffix(c.Path, "/ca.crt") {
				t.Errorf("%s: the CA file was rewritten", s.Name)
			}
		}
	}
	// Only the named servers.
	rw.world.log = nil
	lb := rw.c.With(spec.RoleLB)[0].Name
	x.Targets = []string{lb}
	if err := x.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, s := range rw.c.Servers {
		if (rw.index("files "+s.Name) >= 0) != (s.Name == lb) {
			t.Errorf("%s: targeted %v", s.Name, s.Name == lb)
		}
	}
	// A replica that is stopped gets its files, and the others are done too.
	var replica string
	for _, s := range rw.c.With(spec.RoleDB) {
		if s.Name != primary {
			replica = s.Name
		}
	}
	rw.world.log, x.Targets = nil, nil
	rw.patroni = map[string]error{replica: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}}
	rw.idle = map[string]bool{replica + " pgbouncer": true}
	if err := x.Run(context.Background()); err != nil || rw.index("files "+replica) < 0 || rw.index("patroni-reload "+primary) < 0 {
		t.Fatalf("%v\n%s", err, strings.Join(rw.log, "\n"))
	}
	x.Targets = []string{"nope"}
	if err := x.Run(context.Background()); err == nil {
		t.Fatal("unknown server accepted")
	}
}
