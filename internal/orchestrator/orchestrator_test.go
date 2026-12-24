package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/patroni"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// world simulates the nodes: which compose projects run where and who leads.
type world struct {
	mu       sync.Mutex
	c        *spec.Cluster
	running  map[string]map[string]bool // node -> project
	primary  string
	log      []string
	failUp   map[string]bool // "node/project"
	noFwConf map[string]bool
	disk     map[string]string // node+path -> content
	vipOn    string            // LB that holds the VIP
	restarts []string
	patches  []map[string]any
	dcs      map[string]any
	hbaErr   bool
	rwDown   bool
	members  map[string]patroni.Member // state and lag Patroni reports for a replica
}

func newWorld(t *testing.T) *world {
	t.Helper()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return &world{c: c, running: map[string]map[string]bool{}, failUp: map[string]bool{}, noFwConf: map[string]bool{}, disk: map[string]string{}}
}

func (w *world) record(s string) {
	w.mu.Lock()
	w.log = append(w.log, s)
	w.mu.Unlock()
}

func (w *world) index(s string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, l := range w.log {
		if l == s {
			return i
		}
	}
	return -1
}

type fakeNode struct {
	w    *world
	name string
}

func (n fakeNode) Apply(_ context.Context, req agent.ApplyRequest) ([]agent.FileResult, error) {
	var out []agent.FileResult
	for _, f := range req.Files {
		for _, s := range render.SecretNames(f.Content) {
			if _, ok := req.Secrets[s]; !ok {
				return nil, fmt.Errorf("secret %s missing", s)
			}
		}
		n.w.mu.Lock()
		ch := n.w.disk[n.name+f.Path] != string(f.Content)
		n.w.disk[n.name+f.Path] = string(f.Content)
		n.w.mu.Unlock()
		out = append(out, agent.FileResult{Path: f.Path, Changed: ch})
	}
	n.w.record("files " + n.name)
	return out, nil
}

func (n fakeNode) ComposeUp(_ context.Context, project string, _ bool) error {
	if n.w.failUp[n.name+"/"+project] {
		return errors.New("compose failed")
	}
	n.w.mu.Lock()
	if n.w.running[n.name] == nil {
		n.w.running[n.name] = map[string]bool{}
	}
	n.w.running[n.name][project] = true
	if project == "postgres" && n.w.primary == "" {
		n.w.primary = n.name
	}
	if project == "keepalived" && n.w.vipOn == "" {
		n.w.vipOn = n.name
	}
	n.w.mu.Unlock()
	n.w.record("up " + n.name + " " + project)
	return nil
}

func (n fakeNode) Pull(_ context.Context, images []string) error {
	n.w.record(fmt.Sprintf("pull %s %d", n.name, len(images)))
	return nil
}

func (n fakeNode) ReloadHAProxy(context.Context) error {
	n.w.record("reload " + n.name)
	return nil
}

func (n fakeNode) ApplyFirewall(context.Context, int) error {
	n.w.record("fw " + n.name)
	return nil
}

func (n fakeNode) ConfirmFirewall(context.Context) error {
	if n.w.noFwConf[n.name] {
		return errors.New("connection timed out")
	}
	n.w.record("fwok " + n.name)
	return nil
}

func (n fakeNode) PGSettings(context.Context, []string) (*agent.PGSettings, error) {
	return &agent.PGSettings{}, nil
}

// Get answers like etcd /health and the Patroni REST API.
func (w *world) Get(_ context.Context, url string) (int, []byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range w.c.Servers {
		if !strings.HasPrefix(url, "https://"+s.IP+":") && !strings.HasPrefix(url, "http://"+s.IP+":") {
			continue
		}
		run := w.running[s.Name]
		switch {
		case strings.HasSuffix(url, ":2379/health"):
			if run["etcd"] {
				return 200, []byte(`{"health":"true","reason":""}`), nil
			}
		case strings.HasSuffix(url, ":2381/metrics"):
			leader := 0
			if s.Name == w.c.With(spec.RoleEtcd)[0].Name {
				leader = 1
			}
			return 200, []byte(fmt.Sprintf("# TYPE etcd_server_is_leader gauge\netcd_server_is_leader %d\n", leader)), nil
		case strings.HasSuffix(url, "/primary"):
			if run["postgres"] && w.primary == s.Name {
				return 200, nil, nil
			}
			if run["postgres"] {
				return 503, nil, nil
			}
		case strings.HasSuffix(url, "/replica"):
			if run["postgres"] && w.primary != s.Name {
				return 200, nil, nil
			}
			if run["postgres"] {
				return 503, nil, nil
			}
		}
		return 0, nil, errors.New("connection refused")
	}
	return 0, nil, fmt.Errorf("unknown host in %s", url)
}

func secretsFor(t *testing.T, c *spec.Cluster) map[string]string {
	files, err := render.Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	sec := map[string]string{}
	for _, fs := range files {
		for _, f := range fs {
			for _, n := range render.SecretNames(f.Content) {
				sec[n] = "s3cret"
			}
		}
	}
	return sec
}

func newRollout(t *testing.T, w *world) *Rollout {
	nodes := map[string]Node{}
	for _, s := range w.c.Servers {
		nodes[s.Name] = fakeNode{w, s.Name}
	}
	return &Rollout{Cluster: w.c, Nodes: nodes, Probe: w, Secrets: secretsFor(t, w.c),
		Options: Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second, PrimaryTimeout: time.Second, ReplicaTimeout: time.Second, SyncTimeout: 10 * time.Millisecond}}
}

func TestRolloutOrder(t *testing.T) {
	w := newWorld(t)
	rep := newRollout(t, w).Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("rollout failed: %s\n%v", rep.Error, w.log)
	}
	first, err := BootstrapNode(w.c)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Primary != first.Name {
		t.Fatalf("primary %s, want %s", rep.Primary, first.Name)
	}
	before := func(a, b string) {
		t.Helper()
		ia, ib := w.index(a), w.index(b)
		if ia < 0 || ib < 0 || ia > ib {
			t.Errorf("%q (at %d) must come before %q (at %d)", a, ia, b, ib)
		}
	}
	db := w.c.With(spec.RoleDB)
	etcd := w.c.With(spec.RoleEtcd)
	lbs := w.c.With(spec.RoleLB)
	for _, s := range w.c.Servers {
		before("files "+s.Name, "fw "+s.Name)
		before("fw "+s.Name, "fwok "+s.Name)
	}
	for _, e := range etcd {
		before("up "+e.Name+" etcd", "up "+first.Name+" postgres")
	}
	for _, s := range db {
		if s.Name != first.Name {
			before("up "+first.Name+" postgres", "up "+s.Name+" postgres")
		}
		before("up "+s.Name+" postgres", "up "+db[0].Name+" pgbouncer")
	}
	repo := w.c.With(spec.RoleRepo)[0].Name
	before("up "+db[len(db)-1].Name+" postgres", "backup "+repo+" stanza-create")
	before("backup "+repo+" stanza-create", "backup "+repo+" check")
	before("backup "+repo+" check", "up "+db[0].Name+" pgbouncer")
	before("up "+db[len(db)-1].Name+" pgbouncer", "up "+lbs[0].Name+" haproxy")
	before("up "+lbs[0].Name+" keepalived", "up "+lbs[1].Name+" haproxy")
	before("up "+lbs[1].Name+" keepalived", "up "+db[0].Name+" exporters")
	if w.index("reload "+lbs[0].Name) < 0 {
		t.Error("first rollout writes haproxy.cfg, so HAProxy should be reloaded")
	}
	if rep.Events[len(rep.Events)-1].Stage != "done" {
		t.Error("last event should be done")
	}
}

func TestRolloutExistingClusterUpdatesPrimaryLast(t *testing.T) {
	w := newWorld(t)
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	// Second run: the leader is another node now (after a failover).
	db := w.c.With(spec.RoleDB)
	w.mu.Lock()
	w.primary = db[1].Name
	w.log = nil
	w.mu.Unlock()
	rep := newRollout(t, w).Run(context.Background())
	if rep.Error != "" {
		t.Fatal(rep.Error)
	}
	if rep.Primary != db[1].Name {
		t.Fatalf("primary %s", rep.Primary)
	}
	last := -1
	for _, s := range db {
		if i := w.index("up " + s.Name + " postgres"); i > last && s.Name != db[1].Name {
			last = i
		}
	}
	if w.index("up "+db[1].Name+" postgres") < last {
		t.Fatalf("primary was touched before the replicas: %v", w.log)
	}
	for _, s := range w.c.With(spec.RoleLB) {
		if w.index("reload "+s.Name) >= 0 {
			t.Errorf("unchanged haproxy.cfg reloaded on %s", s.Name)
		}
	}
}

// The pooler of a read server opens a few databases only, so the primary
// cannot become one.
func TestRolloutRefusesPrimaryAsReadServer(t *testing.T) {
	w := newWorld(t)
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	w.mu.Lock()
	w.primary, w.log = w.c.With(spec.RoleDB)[2].Name, nil
	w.mu.Unlock()
	for i := range w.c.Servers {
		if w.c.Servers[i].Name == w.primary {
			w.c.Servers[i].ReadServer = &spec.ReadServer{Port: 5436, Databases: []string{"sales"}}
		}
	}
	rep := newRollout(t, w).Run(context.Background())
	if !strings.Contains(rep.Error, "is the primary now") || len(w.log) > 0 {
		t.Fatalf("%q, done: %v", rep.Error, w.log)
	}
}

func TestRolloutStopsWhenFirewallNotConfirmed(t *testing.T) {
	w := newWorld(t)
	lb := w.c.With(spec.RoleLB)[0].Name
	w.noFwConf[lb] = true
	rep := newRollout(t, w).Run(context.Background())
	if rep.Error == "" || !strings.Contains(rep.Error, "rolls back") {
		t.Fatalf("got %q", rep.Error)
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "up ") || strings.HasPrefix(l, "pull ") {
			t.Fatalf("services started after a firewall failure: %v", w.log)
		}
	}
}

func TestRolloutPrimaryTimeout(t *testing.T) {
	w := newWorld(t)
	r := newRollout(t, w)
	r.Options.PrimaryTimeout = 50 * time.Millisecond
	// Patroni comes up but never wins the leader race.
	w.primary = "nobody"
	rep := r.Run(context.Background())
	if !strings.Contains(rep.Error, "did not become primary") {
		t.Fatalf("got %q", rep.Error)
	}
	for _, s := range w.c.With(spec.RoleDB)[1:] {
		if w.index("up "+s.Name+" postgres") >= 0 {
			t.Fatal("replicas started without a primary")
		}
	}
}

func TestRolloutMissingSecret(t *testing.T) {
	w := newWorld(t)
	r := newRollout(t, w)
	delete(r.Secrets, "pg_superuser")
	if rep := r.Run(context.Background()); !strings.Contains(rep.Error, "pg_superuser") {
		t.Fatalf("got %q", rep.Error)
	}
}

func TestImages(t *testing.T) {
	w := newWorld(t)
	for _, s := range w.c.Servers {
		imgs := Images(w.c, s)
		for _, i := range imgs {
			if !strings.HasPrefix(i, w.c.Images.Registry+"/") {
				t.Errorf("%s: %s not from the registry", s.Name, i)
			}
		}
		if s.Has(spec.RoleDB) && len(imgs) < 2 {
			t.Errorf("%s: %v", s.Name, imgs)
		}
	}
}

func (n fakeNode) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	n.w.record("backup " + n.name + " " + r.Kind)
	return &agent.BackupRun{Kind: r.Kind, OK: true}, nil
}

func (fakeNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	return &agent.BackupState{Last: map[string]*agent.BackupRun{}}, nil
}

func (fakeNode) BackupInfo(context.Context) (json.RawMessage, error) {
	return json.RawMessage(`[]`), nil
}

func (fakeNode) ReloadMonitoring(context.Context) error { return nil }

func (fakeNode) Hashes(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (fakeNode) DBRoleSettings(context.Context) ([]agent.DBRoleSetting, error) { return nil, nil }
func (fakeNode) ApplyDBRole(context.Context, []agent.DBRoleChange) error       { return nil }
func (fakeNode) ResetAutoConf(context.Context) error                           { return nil }

func (fakeNode) Sandbox(context.Context, agent.SandboxRequest) (*agent.SandboxResult, error) {
	return &agent.SandboxResult{OK: true, Stage: "ok", Errors: []string{}}, nil
}

func (n fakeNode) Facts(context.Context) (agent.Facts, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	f := agent.Facts{Addresses: []string{"127.0.0.1"}}
	if n.w.vipOn == n.name {
		f.Addresses = append(f.Addresses, n.w.c.Network.VIP)
	}
	return f, nil
}

func (n fakeNode) RestartContainer(_ context.Context, name string) error {
	n.w.record("restart " + n.name + " " + name)
	return nil
}

func (n fakeNode) ReloadPgBouncer(context.Context) error {
	n.w.record("pgb-reload " + n.name)
	return nil
}

// Every compose project PgFort renders must be on the agent's allow-list.
func TestAgentManagesEveryProject(t *testing.T) {
	c := newWorld(t).c
	c.Servers = append(c.Servers, spec.Server{Name: "minio", IP: "10.10.0.7", Roles: []spec.Role{spec.RoleMinIO}})
	c.Backup.Repo2 = spec.Repo2{Type: "minio"}
	c.Monitoring.Loki.Enabled = true
	c.ApplyDefaults()
	files, err := render.Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, fs := range files {
		for _, f := range fs {
			p := strings.TrimSuffix(strings.TrimPrefix(f.Path, "/app/"), "/docker-compose.yml")
			if p != f.Path && strings.HasSuffix(f.Path, "/docker-compose.yml") && p != "pgfort-agent" && !agent.Projects[p] {
				t.Errorf("project %s is rendered but the agent refuses it", p)
			}
		}
	}
}
