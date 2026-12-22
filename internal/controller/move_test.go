package controller

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/migrate"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgmigrate"
	"github.com/nos486/pgforge/internal/spec"
)

// moveFake is every agent of the clusters at once. It records what a move
// asks for.
type moveFake struct {
	objNode
	log       *[]string
	src       *agent.MoveSource
	roles     *agent.MoveRoles
	dbs       []string
	status    *pgmigrate.Status
	routeFail bool
	restart   *int // agent failures before it answers again, for the work after the switch
}

func (moveFake) Facts(context.Context) (agent.Facts, error) {
	return agent.Facts{Addresses: []string{"10.50.0.100", "10.50.0.101"}}, nil
}
func (f moveFake) MoveInspect(context.Context, string, int) (*agent.MoveSource, error) {
	return f.src, nil
}
func (f moveFake) MoveSource(_ context.Context, r agent.MoveSourceRequest) error {
	*f.log = append(*f.log, r.Action)
	return nil
}
func (f moveFake) MoveRoles(context.Context, agent.MoveRolesRequest) (*agent.MoveRoles, error) {
	return f.roles, nil
}
func (f moveFake) MoveSettings(context.Context, agent.MoveSettingsRequest) error { return nil }
func (f moveFake) EntryPause(_ context.Context, r agent.EntryPauseRequest) error {
	if r.Action == "reload" && f.routeFail {
		return errors.New("no route")
	}
	return nil
}
func (f moveFake) MigrationTargetFacts(context.Context) (*agent.MigrationTarget, error) {
	return &agent.MigrationTarget{Version: "18.1", VersionNum: 180001, Databases: f.dbs}, nil
}
func (f moveFake) MigrationCopyStart(context.Context, agent.MigrationCopyRequest) error {
	if f.restart != nil {
		*f.log = append(*f.log, "copy-start")
		f.status.Settled = true
	}
	return nil
}
func (f moveFake) MigrationCopyStatus(context.Context, string) (*pgmigrate.Status, error) {
	if f.restart != nil && *f.restart > 0 {
		*f.restart--
		return nil, errors.New("connection refused")
	}
	return f.status, nil
}
func (f moveFake) MigrationCopyAction(_ context.Context, a agent.MigrationAction) error {
	*f.log = append(*f.log, "copy-"+a.Action)
	return nil
}

func moveWorld(t *testing.T) (*Server, string, *moveFake) {
	t.Helper()
	old := movePoll
	movePoll = time.Millisecond
	t.Cleanup(func() { movePoll = old })
	ts, s, _, _ := registryServer(t)
	b, _ := os.ReadFile("../../examples/standard.yaml")
	reason := map[string]string{"X-PGForge-Reason": "test", "If-Match": "0"}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/second", []byte(ownServers(string(b), "second", 1)), reason); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main/entry", []byte(`{"enabled":true,"routes":[]}`), reason); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	for _, name := range []string{"main", "second"} {
		row, _ := s.Store.GetCluster(context.Background(), name)
		s.recordApply(Job{ID: newID(), Kind: "apply", Cluster: name, Version: row.Version, Started: time.Now()}, time.Now(), nil)
	}
	pg, open := &livePG{dcs: map[string]string{}}, make(chan struct{})
	close(open)
	f := &moveFake{objNode: objNode{liveNode{okNode{open}, pg}, &fakeDB{}}, log: &[]string{}, roles: &agent.MoveRoles{},
		src: &agent.MoveSource{Facts: &agent.MigrationFacts{Version: "18.1", VersionNum: 180001, TrackCounts: true, Encoding: "UTF8", WALLevel: "logical",
			Tables: []agent.MigrationTable{{Schema: "public", Name: "big", CopyBytes: 2 << 30, Changes: 9, ReplicaIdent: true, Readable: true}, {Schema: "public", Name: "nokey", CopyBytes: 2 << 30, Changes: 9, Readable: true}}}}}
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = *f
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: labPatroni{pg}}, nil
	}
	return s, ts.URL, f
}

func TestMoveCheck(t *testing.T) {
	s, _, f := moveWorld(t)
	ctx := context.Background()
	codes := func(database, to string) string {
		t.Helper()
		k, err := s.checkMove(ctx, "main", database, to)
		if err != nil {
			return err.Error()
		}
		var out []string
		for _, x := range k.Findings {
			out = append(out, x.Severity+" "+x.Code)
		}
		return strings.Join(out, ", ")
	}
	if got := codes("app", "second"); got != "warning table.big" {
		t.Errorf("a clean move: %s", got)
	}
	if k, _ := s.checkMove(ctx, "main", "app", "second"); k.From != "main" || k.Synced != 1 || !strings.Contains(k.Findings[0].Message, "public.nokey") {
		t.Errorf("%+v", k)
	}
	if got := codes("app", "main"); !strings.Contains(got, "already") {
		t.Error(got)
	}
	f.dbs, f.roles = []string{"postgres", "app"}, &agent.MoveRoles{Conflicts: []string{"web"}}
	if got := codes("app", "second"); got != "blocker database.exists, blocker role.password, warning table.big" {
		t.Error(got)
	}
	f.dbs, f.roles = nil, &agent.MoveRoles{}
	// A version that waits for Apply would go out with the move.
	row, _ := s.Store.GetCluster(ctx, "second")
	if _, err := s.Store.PutCluster(ctx, "second", row.Spec+"\n# note\n", row.Version, "t", "t"); err != nil {
		t.Fatal(err)
	}
	if got := codes("app", "second"); !strings.HasPrefix(got, "blocker pending") {
		t.Error(got)
	}
}

// The phase decides whether an interrupted switch goes back or forward.
func TestMoveSettles(t *testing.T) {
	for name, c := range map[string]struct {
		phase  string
		back   bool
		status *pgmigrate.Status
		fail   bool
		want   string // what the source was told
		after  string
	}{
		"not copied":              {moveSwitch, false, &pgmigrate.Status{Phase: pgmigrate.PhaseFollowing, Running: true}, false, "unlock", moveCopy},
		"no answer":               {moveSwitch, false, nil, false, "unlock", moveCopy},
		"copied":                  {moveSwitch, false, &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched, Settled: true}, false, "seal copy-forget close", moveDone},
		"copied, but taken back":  {moveSwitch, true, &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched}, false, "unlock", moveCopy},
		"route changed":           {moveRoute, false, &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched, Settled: true}, false, "seal copy-forget close", moveDone},
		"a pooler does not reply": {moveRoute, false, &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched}, true, "", moveRoute},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, f := moveWorld(t)
			ctx := context.Background()
			f.status, f.routeFail = c.status, c.fail
			s.ApplyOptions = orchestrator.Options{PollInterval: time.Millisecond, DCSSettle: time.Millisecond, LBCheckTimeout: time.Millisecond, SkipFirewall: true}
			home, _ := s.loadSpec(ctx, "main")
			if err := s.moveRollout(ctx, "second", "t", "t", func(orchestrator.Event) {}, func(c *spec.Cluster) { c.Network.EntrySources = home.EntryAddresses() }); err != nil {
				t.Fatal(err)
			}
			m := &dbMove{Database: "app", From: "main", To: "second", Phase: c.phase, Back: c.back, By: "t"}
			r := &moveRun{s: s, home: "main", m: m, who: "t", reason: "t", emit: func(orchestrator.Event) {}}
			err := r.next(ctx)
			if got := strings.Join(*f.log, " "); got != c.want {
				t.Errorf("source: %q, want %q (%v)", got, c.want, err)
			}
			if m.Phase != c.after {
				t.Errorf("phase %s, want %s (%v)", m.Phase, c.after, err)
			}
			if m.Back {
				t.Error("still going back")
			}
			h, _ := s.loadSpec(ctx, "main")
			if moved := len(h.Entry.Routes) == 1; moved != (c.after != moveCopy) {
				t.Errorf("routes: %+v", h.Entry.Routes)
			}
		})
	}
}

// An agent that restarts after the switch goes on with the foreign keys and
// the materialized views before its records are removed.
func TestMoveSettlesCopy(t *testing.T) {
	for want, st := range map[string]pgmigrate.Status{
		"copy-start copy-forget": {Phase: pgmigrate.PhaseSwitched, Problems: []string{"a"}},
		"copy-forget":            {Phase: pgmigrate.PhaseSwitched, Problems: []string{"a"}, Error: "disk full"},
	} {
		s, _, f := moveWorld(t)
		down := 3
		f.status, f.restart = &st, &down
		to, _ := s.loadSpec(context.Background(), "second")
		m := &dbMove{Database: "app", From: "main", To: "second", Phase: moveFinish}
		err := (&moveRun{s: s, home: "main", m: m}).settleCopy(context.Background(), to)
		if got := strings.Join(*f.log, " "); err != nil || got != want {
			t.Errorf("%q, want %q: %v", got, want, err)
		}
		if failed := strings.Contains(strings.Join(m.Notes, " "), "disk full"); failed != (st.Error != "") || m.Notes[0] != "a" {
			t.Errorf("notes: %q", m.Notes)
		}
	}
}

// The databases of a cluster that became a DR standby site are at its primary
// site. A move ends there, and the shared address says what to do.
func TestMoveAndEntryAfterDR(t *testing.T) {
	s, url, f := moveWorld(t)
	ctx := context.Background()
	reason := map[string]string{"X-PGForge-Reason": "test"}
	b, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", url+"/api/v1/clusters/third", []byte(ownServers(string(b), "third", 2)), map[string]string{"X-PGForge-Reason": "test", "If-Match": "0"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	m := &dbMove{Database: "app", From: "main", To: "second", Phase: moveCopy, By: "t"}
	if err := s.putMove(ctx, "main", "app", m); err != nil {
		t.Fatal(err)
	}
	if x, err := s.moveOn(ctx, "second", "third"); err != nil || x == nil {
		t.Errorf("the move is not seen: %v %v", x, err)
	}
	if x, _ := s.moveOn(ctx, "third"); x != nil {
		t.Error("another cluster is held up by the move")
	}
	do := func(body string) (int, string) {
		resp, out := req(t, "POST", url+"/api/v1/clusters/main/moves/app", []byte(body), reason)
		if resp.StatusCode == 202 {
			if j := waitJob(t, url, out["job"].(string)); j["error"] != nil {
				t.Fatalf("job: %v", j)
			}
		}
		return resp.StatusCode, stringify(out)
	}
	if code, out := do(`{"action":"abandon"}`); code != 409 {
		t.Errorf("a move that works was abandoned: %d %s", code, out)
	}

	// A DR operation made "main", the home and the source, a standby.
	standby := func(name, primary string) {
		t.Helper()
		row, _ := s.Store.GetCluster(ctx, name)
		c, _ := s.loadSpec(ctx, name)
		p, _ := s.loadSpec(ctx, primary)
		c = asStandbySite(c, p)
		c.Network.MoveReaders = []string{"10.9.9.9"}
		text, _ := yaml.Marshal(c)
		if _, err := s.Store.PutCluster(ctx, name, string(text), row.Version, "t", "t"); err != nil {
			t.Fatal(err)
		}
	}
	standby("main", "third")
	h, _ := s.loadSpec(ctx, "main")
	for _, x := range h.Validate() {
		if x.Rule == "entry" && x.Severity == spec.Blocker {
			t.Errorf("the site cannot be applied any more: %s", x.Message)
		}
	}
	if err := s.resumeMoveCopy(ctx, "main", m); err != nil || !m.Stopped || !strings.Contains(m.Error, "main is a DR standby site") {
		t.Errorf("%+v %v", m, err)
	}
	if _, err := s.checkMove(ctx, "main", "other", "second"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Errorf("a move from a standby site: %v", err)
	}

	// It was in the middle of the switch: the lock went along to the new site.
	m.Phase = moveSwitch
	_ = s.putMove(ctx, "main", "app", m)
	f.status = &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched}
	*f.log = nil
	if code, out := do(`{"action":"abandon"}`); code != 202 {
		t.Fatal(code, out)
	}
	if got := strings.Join(*f.log, " "); got != "copy-stop copy-forget unlock close" {
		t.Errorf("undone: %s", got)
	}
	if all, _ := s.moves(ctx, "main"); len(all) != 0 {
		t.Errorf("the move is still there: %v", all)
	}
	if h, _ = s.loadSpec(ctx, "main"); len(h.Network.MoveReaders) != 0 || len(h.Entry.Routes) != 0 {
		t.Errorf("%+v %+v", h.Network.MoveReaders, h.Entry)
	}

	// The home keeps its address; its own databases can go to the new site.
	body := `{"enabled":true,"routes":[{"database":"app","cluster":"third"}]}`
	if resp, out := req(t, "PUT", url+"/api/v1/clusters/main/entry", []byte(body), reason); resp.StatusCode != 200 {
		t.Errorf("%d %v", resp.StatusCode, out)
	}
	h, _ = s.loadSpec(ctx, "main")
	if err := s.syncEntry(ctx, h, func(orchestrator.Event) {}); err != nil {
		t.Errorf("a standby home: %v", err)
	}
	third, _ := s.loadSpec(ctx, "third")
	if todo := s.afterRoleChange(ctx, third, "x"); len(todo) != 1 || strings.Contains(todo[0], "main") {
		t.Errorf("%q", todo)
	}
	standby("third", "second")
	if err := s.syncEntry(ctx, h, func(orchestrator.Event) {}); err != nil {
		t.Errorf("a route to a standby site fails every apply: %v", err)
	}
	// Turned on anew it would have no writable database of its own.
	if resp, _ := req(t, "PUT", url+"/api/v1/clusters/third/entry", []byte(`{"enabled":true,"routes":[]}`), reason); resp.StatusCode != 422 {
		t.Errorf("on at a standby site: %d", resp.StatusCode)
	}
	if !servesOther(&spec.Cluster{Name: "x"}, third) || servesOther(h, third) || servesOther(h, h) {
		t.Error("servesOther")
	}
}

func TestMoveRequests(t *testing.T) {
	s, url, f := moveWorld(t)
	ctx := context.Background()
	reason := map[string]string{"X-PGForge-Reason": "test"}
	post := func(path, body string) (int, string) {
		resp, out := req(t, "POST", url+"/api/v1/clusters/main/"+path, []byte(body), reason)
		return resp.StatusCode, stringify(out)
	}
	if code, out := post("moves/app", `{"action":"switch"}`); code != 404 {
		t.Error(code, out)
	}
	m := &dbMove{Database: "app", From: "main", To: "second", Phase: moveCopy, By: "t", Stopped: true}
	if err := s.putMove(ctx, "main", "app", m); err != nil {
		t.Fatal(err)
	}
	for body, want := range map[string]int{
		`{"action":"switch","max_pause_seconds":115}`:                  400, // over query_wait_timeout
		`{"action":"switch","max_pause_seconds":30,"wait_seconds":25}`: 400,
		`{"action":"drop_old","confirm":"app"}`:                        409,
		`{"action":"explode"}`:                                         400,
	} {
		if code, out := post("moves/app", body); code != want {
			t.Errorf("%s: %d %s", body, code, out)
		}
	}
	if resp, _ := req(t, "PUT", url+"/api/v1/clusters/main/entry", []byte(`{"enabled":false}`), reason); resp.StatusCode != 409 {
		t.Errorf("the shared address changed during a move: %d", resp.StatusCode)
	}
	if k, err := s.checkMove(ctx, "main", "other", "second"); err != nil || k.blocker() == "" || k.Findings[0].Code != "busy" {
		t.Errorf("a second move: %+v %v", k, err)
	}
	// A copy that is complete although the switch went back is out of date.
	m.Stopped = false
	f.status = &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched}
	if err := s.resumeMoveCopy(ctx, "main", m); err != nil || !m.Stopped || !strings.Contains(m.Error, "out of date") {
		t.Errorf("%+v %v", m, err)
	}
	m.Phase = moveDone
	_ = s.putMove(ctx, "main", "app", m)
	if k, _ := s.checkMove(ctx, "main", "app", "second"); k.Findings[0].Code != "old_copy" || k.Findings[0].Severity != migrate.Blocker {
		b, _ := json.Marshal(k)
		t.Errorf("%s", b)
	}
	if code, out := post("moves/app", `{"action":"drop_old","confirm":"App"}`); code != 400 {
		t.Error(code, out)
	}
}
