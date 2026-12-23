package controller

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

const promoteBody = `{"confirm":"dr","fence_primary":true,"accept_rpo_bytes":16777216,"clients_redirect_planned":true}`

// drBreak is a drNode with a hook that runs before a step.
type drBreak struct {
	drNode
	hook func(step, node string) error
}

func (n drBreak) StopForRebuild(ctx context.Context) error {
	if err := n.hook("stop", n.name); err != nil {
		return err
	}
	return n.drNode.StopForRebuild(ctx)
}

func (n drBreak) ComposeUp(ctx context.Context, project string, recreate bool) error {
	if err := n.hook("up", n.name); err != nil {
		return err
	}
	return n.drNode.ComposeUp(ctx, project, recreate)
}

func (n drBreak) BackupRun(ctx context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	if err := n.hook("backup", n.name); err != nil {
		return nil, err
	}
	return n.drNode.BackupRun(ctx, r)
}

type drCalls struct {
	t    *testing.T
	s    *Server
	w    *drWorld
	base string
	hook func(step, node string) error
}

func newDRCalls(t *testing.T) *drCalls {
	s, w, ts := drServer(t)
	c := &drCalls{t: t, s: s, w: w, base: ts.URL}
	orig := s.Connect
	s.Connect = func(x *spec.Cluster) (*orchestrator.Conn, error) {
		conn, err := orig(x)
		if err != nil {
			return nil, err
		}
		for name, n := range conn.Nodes {
			conn.Nodes[name] = drBreak{n.(drNode), func(step, node string) error {
				if c.hook == nil {
					return nil
				}
				return c.hook(step, node)
			}}
		}
		return conn, nil
	}
	now := time.Now().Add(-time.Hour)
	for _, n := range []string{"main", "dr"} {
		_, _, v, err := s.storedCluster(context.Background(), n)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Store.AddApply(context.Background(), store.Apply{Job: "first-" + n, Cluster: n, Version: v, Kind: "apply", Actor: "t", Started: now, Finished: now, OK: true}); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// post returns the refusal, or the job's error.
func (c *drCalls) post(path, body string) (code int, msg string) {
	c.t.Helper()
	resp, out := req(c.t, "POST", c.base+"/api/v1/clusters/"+path, []byte(body), map[string]string{"X-PGForge-Reason": "t"})
	if resp.StatusCode != 202 {
		return resp.StatusCode, stringify(out)
	}
	if e := waitJob(c.t, c.base, out["job"].(string))["error"]; e != nil {
		msg = e.(string)
	}
	return 202, msg
}

func (c *drCalls) marked(name string) bool {
	c.t.Helper()
	x, err := c.s.supersededBy(context.Background(), name)
	if err != nil {
		c.t.Fatal(err)
	}
	return x != nil
}

// applied checks that the newest version counts as applied.
func (c *drCalls) applied(name string) {
	c.t.Helper()
	_, _, v, _ := c.s.storedCluster(context.Background(), name)
	if a, err := c.s.appliedVersion(context.Background(), name); err != nil || a != v {
		c.t.Errorf("%s: version %d is stored, %d counts as applied (%v)", name, v, a, err)
	}
}

func (c *drCalls) set(f func()) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	f()
}

func (c *drCalls) calls() string {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	return strings.Join(c.w.calls, ", ")
}

func TestFailbackGoesOn(t *testing.T) {
	limit := drStartLimit
	drStartLimit = 50 * time.Millisecond
	defer func() { drStartLimit = limit }()
	const back = `{"confirm":"main","primary":"dr"}`
	broken := func(t *testing.T) *drCalls {
		c := newDRCalls(t)
		if code, e := c.post("dr/dr/promote", promoteBody); code != 202 || e != "" {
			t.Fatal(code, e)
		}
		// The new primary site goes away while the old one stops.
		c.hook = func(step, node string) error {
			if step == "stop" {
				c.set(func() { c.w.sites["10.30."].down = true })
			}
			return nil
		}
		if code, e := c.post("main/dr/failback", back); code != 202 || !strings.Contains(e, "nothing to copy") {
			t.Fatal(code, e)
		}
		c.applied("main") // its role has changed, whatever became of the job
		c.hook = nil
		c.set(func() { c.w.sites["10.30."].down, c.w.calls = false, nil })
		if !c.marked("main") {
			t.Fatal("the old primary could start")
		}
		if code, e := c.post("main/apply", `{}`); code != 409 || !strings.Contains(e, "Run Failback again") {
			t.Error(code, e)
		}
		if code, e := c.post("main/dr/drop-copy", `{"confirm":"main","server":"pg-node1","copy":"pgdata.dr-rebuild-20260101T000000"}`); code != 202 || e != "" {
			t.Error(code, e)
		}
		if code, e := c.post("main/dr/failback", `{"confirm":"main","primary":"third"}`); code != 400 {
			t.Error(code, e)
		}
		return c
	}

	t.Run("nothing was copied", func(t *testing.T) {
		c := broken(t)
		if code, e := c.post("main/dr/failback", back); code != 202 || e != "" {
			t.Fatal(code, e)
		}
		if c.marked("main") || !strings.Contains(c.calls(), "set-aside pg-node1") {
			t.Error(c.calls())
		}
		if code, e := c.post("main/dr/failback", back); code != 400 || !strings.Contains(e, "use Rebuild") {
			t.Error(code, e)
		}
	})
	t.Run("it follows already", func(t *testing.T) {
		c := broken(t)
		c.set(func() {
			st := c.w.sites["10.10."]
			st.leader, st.role, st.down = "pg-node1", "standby_leader", false
		})
		if code, e := c.post("main/dr/rebuild", `{"confirm":"main"}`); code != 409 || !strings.Contains(e, "Run Failback again") {
			t.Error(code, e)
		}
		c.set(func() { c.w.calls = nil })
		if code, e := c.post("main/dr/failback", back); code != 202 || e != "" {
			t.Fatal(code, e)
		}
		if got := c.calls(); c.marked("main") || strings.Contains(got, "stop") || strings.Contains(got, "set-aside") {
			t.Error(got)
		}
	})
	t.Run("another server still has its old data", func(t *testing.T) {
		// The first failback was a rewind, which leaves that to the end.
		c := broken(t)
		c.set(func() {
			st := c.w.sites["10.10."]
			st.leader, st.role, st.down, st.off = "pg-node1", "standby_leader", false, "pg-node3"
			c.w.calls = nil
		})
		if code, e := c.post("main/dr/failback", back); code != 202 || e != "" {
			t.Fatal(code, e)
		}
		if got := c.calls(); !strings.HasPrefix(got, "stop pg-node3, set-aside pg-node3, up pg-node3") || strings.Contains(got, "pg-node1") {
			t.Error(got)
		}
	})
	t.Run("a replica fails", func(t *testing.T) {
		c := broken(t)
		c.hook = func(step, node string) error {
			if step == "up" && node == "pg-node2" {
				return errors.New("no space left on device")
			}
			return nil
		}
		if code, e := c.post("main/dr/failback", back); code != 202 || !strings.Contains(e, "no space left") {
			t.Fatal(code, e)
		}
		if c.marked("main") {
			t.Error("a DR site that follows is still marked as replaced")
		}
	})
}

func TestPromoteThatFailsTakesTheMarkBack(t *testing.T) {
	c := newDRCalls(t)
	c.w.sites["10.30."].stuck = true
	if code, e := c.post("dr/dr/promote", promoteBody); code != 202 || e == "" {
		t.Fatal(code, e)
	}
	if c.marked("main") {
		t.Error("main is marked as replaced by a site that is still its DR site")
	}

	// The mark stays when nobody knows; then the only primary is not stopped.
	ctx := context.Background()
	if err := c.s.putSuperseded(ctx, "main", &superseded{By: "dr", At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	c.set(func() { c.w.sites["10.10."].down, c.w.calls = false, nil })
	c.s.watchSuperseded(ctx)
	if x, _ := c.s.supersededBy(ctx, "main"); x == nil || !x.Running || !x.Alone {
		t.Errorf("%+v", x)
	}
	var b strings.Builder
	c.s.supersededMetrics(ctx, &b)
	if !strings.Contains(b.String(), `{cluster="main"} 0`) {
		t.Error(b.String())
	}
	if code, e := c.post("main/dr/replaced", `{"action":"stop","confirm":"main"}`); code != 409 || !strings.Contains(e, "would leave none") {
		t.Error(code, e)
	}
	if got := c.calls(); got != "" {
		t.Error(got)
	}
}

func TestSwitchoverGivesUpALostPrimarySite(t *testing.T) {
	limit := drGoneLimit
	drGoneLimit = 50 * time.Millisecond
	defer func() { drGoneLimit = limit }()
	c := newDRCalls(t)
	d, err := c.s.siteContext(context.Background(), "main", nil)
	if err != nil {
		t.Fatal(err)
	}
	c.set(func() { c.w.sites["10.10."].down = true })
	t0 := time.Now()
	if _, err := c.s.waitOwnRole(context.Background(), d, "standby_leader"); err == nil || !strings.Contains(err.Error(), "no database server of main") {
		t.Error(err)
	}
	if time.Since(t0) > 5*time.Second {
		t.Error("it waited for the demotion")
	}
}

func TestSwitchoverStoppedAfterTheRolesWereStored(t *testing.T) {
	c := newDRCalls(t)
	c.w.sites["10.30."].lsn = c.w.sites["10.10."].lsn
	bg := context.Background()
	d, err := c.s.siteContext(bg, "dr", nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.s.siteContext(bg, "main", nil)
	if err != nil {
		t.Fatal(err)
	}
	// The controller stops before the first backup of the new primary site.
	ctx, cancel := context.WithCancel(bg)
	c.hook = func(step, _ string) error {
		if step == "backup" {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	if _, err := c.s.siteSwitch(ctx, d, p, "admin", "t", true, evFunc(func(orchestrator.Event) {})); err == nil {
		t.Fatal("no error")
	}
	if dr, _, _ := c.s.loadDRSpec(bg, "dr"); dr.IsStandbyCluster() {
		t.Fatal("the roles were not stored")
	}
	if x, err := c.s.siteChangeOf(bg, "dr"); err != nil || x == nil {
		t.Fatalf("nothing is left to end: %v", err)
	}
	c.hook = nil
	c.set(func() { c.w.calls = nil })
	c.s.endSwitches(bg)
	for i := 0; c.s.jobs.busy("dr") && i < 1000; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if x, _ := c.s.siteChangeOf(bg, "dr"); x != nil {
		t.Errorf("%+v", x)
	}
	if got := c.calls(); !strings.Contains(got, "backup incr") || strings.Contains(got, "promote") {
		t.Error(got)
	}
	for _, n := range []string{"main", "dr"} {
		if l := c.s.drEvents(bg, n); len(l) != 1 || l[0].Kind != "switchover" {
			t.Errorf("%s: %+v", n, l)
		}
	}
}

// The position names the timeline of the last restart point. The mark needs the
// one the site followed: the old primary site had it before the promotion.
func TestPromotionMarksTheTimelineTheSiteFollowed(t *testing.T) {
	c := newDRCalls(t)
	if code, e := c.post("dr/dr/promote", promoteBody); code != 202 || e != "" {
		t.Fatal(code, e)
	}
	if x, _ := c.s.supersededBy(context.Background(), "main"); x == nil || x.Timeline != 2 {
		t.Fatalf("%+v", x)
	}
}

// An old primary site that came back and was made a standby by hand streams, but
// it may have rows of its own under that.
func TestFailbackOfASiteThatCameBackCopies(t *testing.T) {
	ctx := context.Background()
	c := newDRCalls(t)
	c.set(func() { c.w.sites["10.30."].history = "00000001.history" })
	if code, e := c.post("dr/dr/promote", promoteBody); code != 202 || e != "" {
		t.Fatal(code, e)
	}
	if x, _ := c.s.supersededBy(ctx, "main"); x == nil || x.Timeline != 1 || x.CameBack {
		t.Fatalf("%+v", x)
	}
	c.set(func() { c.w.sites["10.10."].down, c.w.sites["10.30."].history = false, "" })
	c.s.watchSuperseded(ctx)
	for i := 0; c.s.jobs.busy("main") && i < 1000; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if x, _ := c.s.supersededBy(ctx, "main"); x == nil || !x.CameBack {
		t.Fatalf("%+v", x)
	}
	c.set(func() {
		c.w.sites["10.10."].role, c.w.sites["10.10."].down, c.w.calls = "standby_leader", false, nil
	})
	const back = `{"confirm":"main","primary":"dr","rewind":true,"discard_old_data":true}`
	if code, e := c.post("main/dr/failback", back); code != 202 || !strings.Contains(e, "from the same position") {
		t.Fatal(code, e)
	}
	if code, e := c.post("main/dr/failback", strings.Replace(back, "true", "false", 1)); code != 202 || e != "" {
		t.Fatal(code, e)
	}
	if got := c.calls(); !strings.Contains(got, "discard pg-node1") {
		t.Error(got)
	}
}

// Every promotion writes down which timelines the site's own archive does not
// have, or has from the time after another site took its place.
func TestPromotionsRecordTheGapsOfTheArchive(t *testing.T) {
	ctx := context.Background()
	c := newDRCalls(t)
	dr := func(name string) spec.DR {
		x, _, err := c.s.loadDRSpec(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return x.DR
	}
	c.w.sites["10.30."].history = "00000001.history"
	if code, e := c.post("dr/dr/promote", promoteBody); code != 202 || e != "" {
		t.Fatal(code, e)
	}
	if g := dr("dr").ArchiveGaps; !slices.Equal(g, []spec.TimelineRange{{From: 1, To: 1}}) {
		t.Errorf("dr: %+v", g)
	}
	const back = `{"confirm":"main","primary":"dr"}`
	// The copy leads to a standby that does not get on.
	limit := drCatchUpLimit
	drCatchUpLimit = 30 * time.Millisecond
	c.hook = func(step, _ string) error {
		if step == "up" {
			c.set(func() {
				c.w.sites["10.10."].stale, c.w.sites["10.10."].lsn, c.w.sites["10.30."].lsn = true, 0x1000000, 0x5000000
			})
		}
		return nil
	}
	if code, e := c.post("main/dr/failback", back); code != 202 || !strings.Contains(e, "stands still") {
		t.Fatal(code, e)
	}
	drCatchUpLimit, c.hook = limit, nil
	if d := dr("main"); d.OwnTimeline != 1 {
		t.Errorf("main: %+v", d)
	}
	c.set(func() { c.w.sites["10.10."].stale = false })
	if code, e := c.post("main/dr/rebuild", `{"confirm":"main"}`); code != 202 || e != "" {
		t.Fatal(code, e)
	}
	// The way back: main followed timeline 2 of dr.
	c.set(func() { c.w.sites["10.10."].history = "00000002.history\n1\t0/5000000" })
	if code, e := c.post("main/dr/switchover", `{"confirm":"main"}`); code != 202 || e != "" {
		t.Fatal(code, e)
	}
	if d := dr("main"); d.OwnTimeline != 0 || !slices.Equal(d.ArchiveGaps, []spec.TimelineRange{{From: 2, To: 2}}) {
		t.Errorf("main: %+v", d)
	}
	if d := dr("dr"); d.OwnTimeline != 2 || len(d.ArchiveGaps) != 1 {
		t.Errorf("dr: %+v", d)
	}

	// A text from before the role change does not take them away.
	x, v, _ := c.s.loadDRSpec(ctx, "main")
	x.DR.ArchiveGaps = nil
	text, _ := yaml.Marshal(x)
	if resp, out := req(t, "PUT", c.base+"/api/v1/clusters/main", text, map[string]string{"If-Match": strconv.Itoa(v), "X-PGForge-Reason": "t"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if g := dr("main").ArchiveGaps; len(g) != 1 {
		t.Errorf("main: %+v", g)
	}
}
