package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// imageNode remembers which images each project was started with, read
// from the compose file on the simulated disk at ComposeUp.
type imageNode struct {
	memberNode
	imgs *sync.Map // node/project -> []string
	fail map[string]bool
}

func (n imageNode) Pull(ctx context.Context, images []string) error {
	if n.fail[n.name+"/pull"] {
		n.w.record("pull-failed " + n.name)
		return errors.New("manifest unknown")
	}
	return n.memberNode.Pull(ctx, images)
}

func (n imageNode) ComposeUp(ctx context.Context, project string, pull bool) error {
	if err := n.memberNode.ComposeUp(ctx, project, pull); err != nil {
		return err
	}
	n.w.mu.Lock()
	b := n.w.disk[n.name+composePath(project)]
	n.w.mu.Unlock()
	n.imgs.Store(n.name+"/"+project, composeImages([]byte(b)))
	return nil
}

func (n imageNode) RunningImages(context.Context) ([]agent.RunningImage, error) {
	var out []agent.RunningImage
	n.imgs.Range(func(k, v any) bool {
		node, project, _ := strings.Cut(k.(string), "/")
		if node == n.name {
			for _, ref := range v.([]string) {
				out = append(out, agent.RunningImage{Container: project, Project: project, Ref: ref, State: "running"})
			}
		}
		return true
	})
	return out, nil
}

func newUpdate(t *testing.T, w *world, before, after *spec.Cluster, fail map[string]bool) (*MinorUpdate, *sync.Map) {
	t.Helper()
	m := newMembership(t, w, before, after, nil)
	imgs := &sync.Map{}
	for name, n := range m.Nodes {
		mn := n.(memberNode)
		m.Nodes[name] = imageNode{memberNode: mn, imgs: imgs, fail: fail}
	}
	// Containers started by the first rollout run the old images.
	for _, s := range before.Servers {
		for _, p := range composeProjects {
			w.mu.Lock()
			b, ok := w.disk[s.Name+composePath(p)]
			w.mu.Unlock()
			if ok {
				imgs.Store(s.Name+"/"+p, composeImages([]byte(b)))
			}
		}
	}
	m.Previous = before
	return &MinorUpdate{Rollout: m.Rollout}, imgs
}

func TestMinorUpdateOrder(t *testing.T) {
	w, before := upWorld(t)
	w.vipOn = "lb-a"
	after := clone(t, before)
	after.Images.Postgres = "pgforge/postgres:18.9@sha256:" + strings.Repeat("b", 64)
	after.Images.Etcd = "pgforge/etcd:3.6.9"
	after.Images.HAProxy = "pgforge/haproxy:3.2.9"
	w.c = after

	changes, err := DiffImages(before, after)
	if err != nil {
		t.Fatal(err)
	}
	by := byServer(changes)
	if !by["pg-node1"]["postgres"] || !by["pg-node1"]["etcd"] || !by["repo"]["pgbackrest"] || !by["lb-b"]["haproxy"] || by["lb-b"]["keepalived"] || by["pg-node1"]["pgbouncer"] {
		t.Fatalf("changes %+v", changes)
	}
	if steps := UpdateSteps(after, changes); len(steps) < 8 {
		t.Fatalf("steps %q", steps)
	}

	u, imgs := newUpdate(t, w, before, after, nil)
	primary := w.primary
	rep := u.Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	if rep.Primary == primary || rep.Primary == "" {
		t.Fatalf("primary %q, want a switchover away from %s", rep.Primary, primary)
	}
	var replicas []string
	for _, s := range after.With(spec.RoleDB) {
		if s.Name != primary {
			replicas = append(replicas, s.Name)
		}
	}
	// Pre-pull on every server before anything restarts.
	firstUp, pulls := -1, 0
	for i, l := range w.log {
		if strings.HasPrefix(l, "up ") && firstUp < 0 {
			firstUp = i
		}
		if strings.HasPrefix(l, "pull ") {
			pulls++
			if firstUp >= 0 {
				t.Fatalf("%q after the first restart", l)
			}
		}
	}
	if pulls != 6 {
		t.Fatalf("%d servers pulled, want 6 (all but the controller)", pulls)
	}
	for _, s := range after.With(spec.RoleEtcd) {
		mustBefore(t, w, "up "+s.Name+" etcd", "up "+replicas[0]+" postgres")
	}
	// The etcd leader (the first etcd server in the fake) goes last.
	mustBefore(t, w, "up pg-node2 etcd", "up pg-node1 etcd")
	mustBefore(t, w, "up repo pgbackrest", "up "+replicas[0]+" postgres")
	mustBefore(t, w, "up "+replicas[0]+" postgres", "up "+replicas[1]+" postgres")
	mustBefore(t, w, "up "+replicas[1]+" postgres", "switchover "+primary+" "+rep.Primary)
	mustBefore(t, w, "switchover "+primary+" "+rep.Primary, "up "+primary+" postgres")
	mustBefore(t, w, "up "+primary+" postgres", "up lb-b haproxy")
	mustBefore(t, w, "up lb-b haproxy", "up lb-a haproxy") // VIP holder last
	if w.index("up lb-a keepalived") >= 0 || w.index("up pg-node1 pgbouncer") >= 0 {
		t.Fatalf("unchanged projects restarted:\n%s", strings.Join(w.log, "\n"))
	}
	v, _ := imgs.Load("pg-node1/postgres")
	if got := strings.Join(v.([]string), ","); !strings.Contains(got, "18.9@sha256:") {
		t.Fatalf("pg-node1 runs %s", got)
	}

	// Rolling back is the same update in the other direction.
	w.log = nil
	w.c = before
	back, _ := newUpdate(t, w, after, before, nil)
	back.Nodes = u.Nodes
	if rep := back.Run(context.Background()); rep.Error != "" {
		t.Fatalf("rollback: %s", rep.Error)
	}
	v, _ = imgs.Load("pg-node1/postgres")
	if got := strings.Join(v.([]string), ","); strings.Contains(got, "18.9") {
		t.Fatalf("pg-node1 still runs %s after the rollback", got)
	}
}

func TestMinorUpdateStopsWhenAPullFails(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Images.Postgres = "pgforge/postgres:18.9"
	w.c = after
	u, _ := newUpdate(t, w, before, after, map[string]bool{"pg-node3/pull": true})
	rep := u.Run(context.Background())
	if rep.Error == "" || !strings.Contains(rep.Error, "pg-node3") {
		t.Fatalf("error %q", rep.Error)
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "up ") {
			t.Fatalf("restarted %q after a failed pull", l)
		}
	}
}

// A replica on a weak network that is far behind neither stops the update nor
// is waited for; it still gets the image and never takes over.
func TestMinorUpdateWithWeakReplicaBehind(t *testing.T) {
	for _, st := range []patroni.Member{
		{State: "streaming", Lag: json.RawMessage("900000000000")},
		{State: "in archive recovery", Lag: json.RawMessage(`"unknown"`)},
		{State: "stopped"},
	} {
		for _, weak := range []bool{true, false} {
			w, before := upWorld(t)
			for i := range before.Servers {
				if before.Servers[i].Name == "pg-node3" {
					before.Servers[i].WeakNetwork, before.Servers[i].NoFailover = weak, weak
				}
			}
			after := clone(t, before)
			after.Images.Postgres = "pgforge/postgres:18.9"
			w.c = after
			w.members = map[string]patroni.Member{"pg-node3": st}
			u, _ := newUpdate(t, w, before, after, nil)
			rep := u.Run(context.Background())
			if !weak || st.State == "stopped" {
				if !strings.Contains(rep.Error, "pg-node3") || w.index("up pg-node3 postgres") >= 0 {
					t.Errorf("%s weak=%v: error %q", st.State, weak, rep.Error)
				}
				continue
			}
			if rep.Error != "" {
				t.Errorf("%s: %s", st.State, rep.Error)
				continue
			}
			if rep.Primary != "pg-node2" || w.index("up pg-node3 postgres") < 0 {
				t.Errorf("%s: primary %s\n%s", st.State, rep.Primary, strings.Join(w.log, "\n"))
			}
		}
	}
}

func TestMinorUpdateRefusesConfigChanges(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Images.Postgres = "pgforge/postgres:18.9"
	after.Parameters = map[string]string{"work_mem": "64MB"}
	if _, err := DiffImages(before, after); err == nil {
		t.Fatal("a parameter change was accepted as an image update")
	}
	same := clone(t, before)
	w.c = same
	u, _ := newUpdate(t, w, before, same, nil)
	if rep := u.Run(context.Background()); !strings.Contains(rep.Error, "no image changes") {
		t.Fatalf("error %q", rep.Error)
	}
}

func TestMinorUpdateVerifiesRunningImage(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Images.PgBouncer = "pgforge/pgbouncer:1.25.9"
	w.c = after
	u, imgs := newUpdate(t, w, before, after, nil)
	// pg-node2's compose up "succeeds" but the container keeps the old image.
	for name, n := range u.Nodes {
		if name == "pg-node2" {
			u.Nodes[name] = staleNode{n.(imageNode)}
		}
	}
	_ = imgs
	rep := u.Run(context.Background())
	if rep.Error == "" || !strings.Contains(rep.Error, "expected") {
		t.Fatalf("error %q", rep.Error)
	}
}

type staleNode struct{ imageNode }

func (n staleNode) ComposeUp(ctx context.Context, project string, pull bool) error {
	return n.memberNode.ComposeUp(ctx, project, pull)
}

func TestMinorUpdateResumeSkipsUpdatedServices(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Images.Postgres = "pgforge/postgres:18.9"
	w.c = after
	u, imgs := newUpdate(t, w, before, after, nil)
	// pg-node2 was updated by an earlier, interrupted run.
	w.mu.Lock()
	imgs.Store("pg-node2/postgres", composeImages([]byte(strings.ReplaceAll(w.disk["pg-node2"+composePath("postgres")], before.Images.Postgres, after.Images.Postgres))))
	w.mu.Unlock()
	if rep := u.Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	if w.index("up pg-node2 postgres") >= 0 || w.index("up pg-node3 postgres") < 0 {
		t.Fatalf("resume:\n%s", strings.Join(w.log, "\n"))
	}
	w.log = nil
	again, _ := newUpdate(t, w, before, after, nil)
	again.Nodes = u.Nodes
	if rep := again.Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "up ") || strings.HasPrefix(l, "switchover") {
			t.Fatalf("a finished update restarted %q", l)
		}
	}
}

// workNode reports long work of its server.
type workNode struct {
	imageNode
	work *sync.Map // node -> []agent.Work
}

func (n workNode) Facts(ctx context.Context) (agent.Facts, error) {
	f, err := n.imageNode.Facts(ctx)
	if w, ok := n.work.Load(n.name); ok {
		f.Work = w.([]agent.Work)
	}
	return f, err
}

func withWork(u *MinorUpdate) *sync.Map {
	work := &sync.Map{}
	for name, n := range u.Nodes {
		u.Nodes[name] = workNode{n.(imageNode), work}
	}
	return work
}

// A backup is not cut: the update does not start during one, and waits for one
// that starts meanwhile.
func TestMinorUpdateWaitsForLongWork(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Images.Postgres = "pgforge/postgres:18.9"
	w.c = after
	u, _ := newUpdate(t, w, before, after, nil)
	work := withWork(u)
	backup := []agent.Work{{What: "full backup of main", Since: time.Now()}}

	work.Store("repo", backup)
	if rep := u.Run(context.Background()); !strings.Contains(rep.Error, "full backup of main") || strings.Contains(strings.Join(w.log, "\n"), "pull ") {
		t.Fatalf("started during a backup: %q", rep.Error)
	}
	// Work on a server that the update does not touch does not matter.
	work.Delete("repo")
	work.Store("controller", backup)
	if busy, err := u.Busy(context.Background()); err != nil || busy != "" {
		t.Fatalf("%q %v", busy, err)
	}

	work.Delete("controller")
	if err := u.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "up ") || strings.HasPrefix(l, "files ") {
			t.Fatalf("the preparation changed a server: %s", l)
		}
	}
	// It starts right after the pre-flight.
	pg := func() bool { return w.index("up pg-node2 postgres") >= 0 || w.index("up pg-node3 postgres") >= 0 }
	u.OnEvent = func(e Event) {
		if e.Stage == "preflight" && e.Status == OK {
			work.Store("repo", backup)
		}
		if strings.HasPrefix(e.Detail, "waits for: full backup") {
			if pg() || w.index("up repo pgbackrest") >= 0 {
				t.Error("restarted during the backup")
			}
			work.Delete("repo")
		}
	}
	if rep := u.Run(context.Background()); rep.Error != "" || !pg() {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	pulls := 0
	for _, l := range w.log {
		if strings.HasPrefix(l, "pull pg-node1") {
			pulls++
		}
	}
	if pulls != 1 {
		t.Fatalf("pulled %d times", pulls)
	}
}

func TestMinorUpdateGivesUpOnEndlessWork(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Images.Postgres = "pgforge/postgres:18.9"
	w.c = after
	u, _ := newUpdate(t, w, before, after, nil)
	work := withWork(u)
	u.Update.QuietTimeout = 20 * time.Millisecond
	u.OnEvent = func(e Event) {
		if e.Stage == "preflight" && e.Status == OK {
			work.Store("pg-node2", []agent.Work{{What: "copy of tables into database app", Since: time.Now()}})
		}
	}
	rep := u.Run(context.Background())
	if !strings.Contains(rep.Error, "copy of tables into database app") || !strings.Contains(rep.Error, "resume") || w.index("up pg-node2 postgres") >= 0 {
		t.Fatalf("%q\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
}

func TestMinorUpdateCentralLogs(t *testing.T) {
	w, before := upWorld(t)
	before.Monitoring.Loki.Enabled = true
	before.ApplyDefaults()
	after := clone(t, before)
	after.Images.Loki, after.Images.Alloy = "pgforge/loki:3.9.9", "pgforge/alloy:1.99.0"
	w.c = after
	u, _ := newUpdate(t, w, before, after, nil)
	if rep := u.Run(context.Background()); rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	if w.index("up controller loki") < 0 || w.index("up pg-node1 alloy") < 0 || w.index("up pg-node1 postgres") >= 0 {
		t.Fatalf("%s", strings.Join(w.log, "\n"))
	}
}
