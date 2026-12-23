package controller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// upgStep posts one step and returns its job.
func upgStep(t *testing.T, url, path, body string, want int) map[string]any {
	t.Helper()
	resp, out := req(t, "POST", url+"/api/v1/clusters/main/upgrade"+path, []byte(body), map[string]string{"X-PGForge-Reason": "x", "If-Match": "1"})
	if resp.StatusCode != want {
		t.Fatalf("%s: %d %v", path, resp.StatusCode, out)
	}
	if want != 202 {
		return out
	}
	return waitJob(t, url, out["job"].(string))
}

func upgState(t *testing.T, s *Server) *UpgradeState {
	t.Helper()
	st, err := s.upgradeState(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func upgMajor(t *testing.T, s *Server) int {
	t.Helper()
	c, err := s.loadSpec(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	return c.PGMajor
}

func TestUpgradeStopsForWhatPGUpgradeRefuses(t *testing.T) {
	w, u, _, url := upgradeServer(t)
	u.live = []agent.UpgradeProblem{{Code: "database.locked", Message: "the database app_old takes no connections"}}
	out := upgStep(t, url, "/rehearse", `{"to":19}`, 422)
	if !strings.Contains(out["error"].(string), "app_old") || len(w.calls) != 0 {
		t.Fatalf("%v %v", out, w.calls)
	}
	u.live = nil
	rehearse(t, url, "19")
	// It appears during the hours of the backup.
	w.calls = nil
	u.hook = func(c string) {
		if c == "backing up full" {
			u.live = []agent.UpgradeProblem{{Code: "prepared.transaction", Message: "the prepared transaction x is open"}}
		}
	}
	j := upgStep(t, url, "", `{"to":19}`, 202)
	if got := strings.Join(w.calls, " | "); j["error"] == nil || strings.Contains(got, "stop") {
		t.Fatalf("%v\n%s", j["error"], got)
	}
}

func TestUpgradeKeptReplicaIsBehind(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	u.ends["pg-node1"], w.calls = "4/F", nil
	j := upgStep(t, url, "", `{"to":19}`, 202)
	got := strings.Join(w.calls, " | ")
	if e, _ := j["error"].(string); !strings.Contains(e, "would lose transactions") || strings.Contains(got, "pg_upgrade") || strings.Contains(got, "dcs") {
		t.Fatalf("%v\n%s", j["error"], got)
	}
	if st := upgState(t, s); st.Phase != upgradeUndone || len(w.up) != 3 || w.leader != "pg-node2" {
		t.Fatalf("%+v %v %s", st, w.up, w.leader)
	}
	// Without a way back it goes on.
	if j := upgStep(t, url, "", `{"to":19,"keep_replica":"none"}`, 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if st := upgState(t, s); st.can(false).Rollback || !st.can(false).Finalize {
		t.Fatalf("%+v", st)
	}
}

func TestUpgradeUndo(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	saved := dcsLeader
	dcsLeader = func(context.Context, *orchestrator.Conn, *spec.Cluster) (string, error) {
		return "", context.DeadlineExceeded
	}
	j := upgStep(t, url, "", `{"to":19}`, 202)
	dcsLeader = saved
	st := upgState(t, s)
	if j["error"] == nil || st.Phase != upgradeBusy || st.Step != stepFiles || st.Error == "" || upgMajor(t, s) != 19 {
		t.Fatalf("%v %+v", j["error"], st)
	}
	// Nothing else may start the servers now, and rollback and finalize are closed.
	resp, out := req(t, "POST", url+"/api/v1/clusters/main/apply", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 409 || !strings.Contains(out["error"].(string), "major upgrade") {
		t.Fatalf("apply: %d %v", resp.StatusCode, out)
	}
	upgStep(t, url, "/rollback", "", 409)
	upgStep(t, url, "/finalize", "", 409)
	upgStep(t, url, "", `{"to":19}`, 409)
	if j := upgStep(t, url, "/undo", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if st := upgState(t, s); st.Phase != upgradeUndone || upgMajor(t, s) != 18 || u.majors["pg-node2"] != 18 || len(w.up) != 3 {
		t.Fatalf("%+v %d %v %v", st, upgMajor(t, s), u.majors, w.up)
	}
	upgStep(t, url, "/continue", "", 409)
}

func TestUpgradeContinuesAfterErrors(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	// The image does not start, and later the replica cannot be rebuilt.
	u.failOn["up pg-node2"] = 1000
	j := upgStep(t, url, "", `{"to":19}`, 202)
	st := upgState(t, s)
	if j["error"] == nil || st.Phase != upgradeBusy || st.Step != stepStart {
		t.Fatalf("%v %+v", j["error"], st)
	}
	if can := st.can(false); can.Undo || !can.Continue || !can.Rollback || can.Finalize {
		t.Fatalf("%+v", can)
	}
	u.failOn = map[string]int{"set-aside pg-node3": 1}
	w.calls = nil
	j = upgStep(t, url, "/continue", "", 202)
	st = upgState(t, s)
	if j["error"] == nil || st.Phase != upgradeDone || st.Step != stepReplicas || strings.Contains(strings.Join(w.calls, " "), "pg_upgrade") {
		t.Fatalf("%v %+v", j["error"], st)
	}
	w.calls = nil
	if j = upgStep(t, url, "/continue", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if got := strings.Join(w.calls, " | "); strings.Contains(got, "backup full") || !strings.Contains(got, "up pg-node3") {
		t.Fatalf("the backup ran again, or the replica was left: %s", got)
	}

	// Finalize closes the way back as soon as it begins.
	u.failOn["finalize pg-node3"] = 1000
	if j = upgStep(t, url, "/finalize", "", 202); j["error"] == nil {
		t.Fatal("finalize succeeded")
	}
	if st = upgState(t, s); st.Phase != upgradeFinalizing || st.can(false).Rollback {
		t.Fatalf("%+v", st)
	}
	w.calls = nil
	upgStep(t, url, "/rollback", "", 409)
	if len(w.calls) != 0 {
		t.Fatal(w.calls)
	}
	u.failOn = map[string]int{}
	if j = upgStep(t, url, "/continue", "", 202); j["error"] != nil || upgState(t, s).Phase != upgradeFinal {
		t.Fatalf("%v %+v", j["error"], upgState(t, s))
	}
}

func TestUpgradeRollback(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	if j := upgStep(t, url, "", `{"to":19}`, 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	// A kept replica that is not on the old major any more is no way back.
	u.majors["pg-node1"], w.calls = 19, nil
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] == nil || slices.Contains(w.calls, "stop pg-node2") || upgState(t, s).Phase != upgradeDone {
		t.Fatalf("%v %v", j["error"], w.calls)
	}
	u.majors["pg-node1"] = 18
	// The upgraded primary does not stop, then its host is dead.
	u.failOn["stopping pg-node2"] = 100000
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] == nil || upgState(t, s).Step != stepStop {
		t.Fatalf("%v", j["error"])
	}
	if j := upgStep(t, url, "/continue", `{"without":["pg-node2"]}`, 202); !strings.Contains(fmt.Sprint(j["error"]), "Patroni on pg-node2 runs") {
		t.Fatalf("it may still be the primary: %v", j["error"])
	}
	u.off["pg-node2"] = true
	upgStep(t, url, "/continue", `{"without":["pg-node1"]}`, 400)
	w.calls = nil
	j := upgStep(t, url, "/continue", `{"without":["pg-node2"]}`, 202)
	got := strings.Join(w.calls, " | ")
	if j["error"] != nil || upgState(t, s).Phase != upgradeWentBack || upgMajor(t, s) != 18 || strings.Contains(got, "set-aside pg-node2") || !strings.Contains(got, "set-aside pg-node3") {
		t.Fatalf("%v %+v\n%s", j["error"], upgState(t, s), got)
	}
}

func TestUpgradeRollbackKeepsTheNewRows(t *testing.T) {
	w, _, _, url := upgradeServer(t)
	rehearse(t, url, "19")
	upgStep(t, url, "", `{"to":19}`, 202)
	w.calls = nil
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if !slices.Contains(w.calls, "keep pg-node2") || slices.Contains(w.calls, "keep pg-node3") {
		t.Fatal(w.calls)
	}
}

// A controller that restarts goes on by itself, from each step.
func TestUpgradeResumes(t *testing.T) {
	for _, step := range []string{stepStop, stepPGUpgrade, stepStore, stepFiles, stepStart} {
		t.Run(step, func(t *testing.T) {
			w, u, s, url := upgradeServer(t)
			rehearse(t, url, "19")
			w.calls = nil
			ctx := context.Background()
			st := upgState(t, s)
			*st = UpgradeState{From: 18, To: 19, Bridge: "pgforge/postgres:18-to-19", Image: "pgforge/postgres:19", Rehearsal: st.Rehearsal, Phase: upgradeBusy, Step: step,
				StepAt: s.now(), Primary: "pg-node2", KeptReplica: "pg-node1", OldVersion: 1, By: "ops", Reason: "x"}
			if step != stepStop {
				w.up, w.leader = map[string]bool{}, ""
			}
			if step != stepStop {
				// pg_upgrade ended while the controller was away, and it did not note the start.
				u.majors["pg-node2"] = 19
				u.runs["pg-node2"] = &agent.UpgradeRun{Kind: "data", Request: agent.UpgradeRequest{OldMajor: 18, NewMajor: 19}, Status: agent.PITRDone, Phase: agent.PhaseUpgraded, Started: time.Now()}
			}
			if err := s.putUpgradeState(ctx, "main", "ops", st); err != nil {
				t.Fatal(err)
			}
			if step == stepFiles || step == stepStart {
				uc, _, err := s.upgradeContextOf(ctx, "main")
				if err != nil {
					t.Fatal(err)
				}
				x := s.upgradeSteps(uc, st, func(orchestrator.Event) {})
				if err := x.store(ctx); err != nil {
					t.Fatal(err)
				}
				_ = x.enter(ctx, upgradeBusy, step)
			}
			s.resumeUpgrades(ctx)
			for i := 0; i < 1000 && s.jobs.busy("main"); i++ {
				time.Sleep(5 * time.Millisecond)
			}
			got := strings.Join(w.calls, " | ")
			if st = upgState(t, s); st.Phase != upgradeDone || st.Step != "" || upgMajor(t, s) != 19 || (step != stepStop) == strings.Contains(got, "pg_upgrade pg-node2") {
				t.Fatalf("%+v\n%s", st, got)
			}
		})
	}
}

func TestUpgradeWaitsAfterALongAbsence(t *testing.T) {
	w, _, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	st := upgState(t, s)
	st.From, st.To, st.Phase, st.Step, st.StepAt, st.Primary = 18, 19, upgradeBusy, stepStop, s.now().Add(-2*time.Hour), "pg-node2"
	if err := s.putUpgradeState(context.Background(), "main", "ops", st); err != nil {
		t.Fatal(err)
	}
	w.calls = nil
	s.resumeUpgrades(context.Background())
	if st = upgState(t, s); st.Error == "" || len(w.calls) != 0 || s.jobs.busy("main") {
		t.Fatalf("%+v %v", st, w.calls)
	}
	// A person repaired it by hand.
	resp, out := req(t, "DELETE", url+"/api/v1/clusters/main/upgrade", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 200 || upgState(t, s).Phase != upgradeDropped {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
}

// appliedMajor is the major of the version that rotations write their files from.
func appliedMajor(t *testing.T, s *Server) (version, major int) {
	t.Helper()
	ctx := context.Background()
	version, err := s.appliedVersion(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	v, err := s.Store.GetVersion(ctx, "main", version)
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := parseSpec(strings.NewReader(v.Spec))
	if err != nil {
		t.Fatal(err)
	}
	return version, c.PGMajor
}

func appliedOnce(t *testing.T, s *Server) {
	t.Helper()
	now := time.Now()
	if err := s.Store.AddApply(context.Background(), store.Apply{Cluster: "main", Job: "first", Kind: "apply", Version: 1, Started: now, Finished: now, OK: true}); err != nil {
		t.Fatal(err)
	}
}

func TestUpgradeAppliedVersion(t *testing.T) {
	_, u, s, url := upgradeServer(t)
	appliedOnce(t, s)
	rehearse(t, url, "19")
	// The job that stores the version fails, and another one finishes it.
	u.failOn["set-aside pg-node3"] = 1
	upgStep(t, url, "", `{"to":19}`, 202)
	if _, major := appliedMajor(t, s); major != 19 {
		t.Fatalf("the servers run 19, applied is %d", major)
	}
	if j := upgStep(t, url, "/continue", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if v, major := appliedMajor(t, s); major != 18 || v == 1 {
		t.Fatalf("after the rollback applied is version %d on %d", v, major)
	}
}

func TestUpgradeAppliedVersionAfterRollbackFromStart(t *testing.T) {
	_, u, s, url := upgradeServer(t)
	appliedOnce(t, s)
	rehearse(t, url, "19")
	u.failOn["up pg-node2"] = 1000
	upgStep(t, url, "", `{"to":19}`, 202)
	if _, major := appliedMajor(t, s); major != 18 {
		t.Fatalf("19 never led, applied is %d", major)
	}
	u.failOn = map[string]int{}
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if v, major := appliedMajor(t, s); major != 18 || v == 1 {
		t.Fatalf("applied is version %d on %d", v, major)
	}
}

func TestRotationRefusesFilesOfAnotherMajor(t *testing.T) {
	_, _, s, url := upgradeServer(t)
	appliedOnce(t, s)
	c, err := s.loadSpec(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	x := s.upgradeSteps(&upgradeCtx{c: c, conn: &orchestrator.Conn{}}, &UpgradeState{From: 18, To: 19, Image: "pgforge/postgres:19"}, nil)
	_, text, err := x.next(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store.PutCluster(context.Background(), "main", text, 1, "ops", "x"); err != nil {
		t.Fatal(err)
	}
	err = s.rotateOne(context.Background(), c, nil, jobAhead{}, orchestrator.ManagedSecret{Name: "patroni_rest"}, "ops", "x", func(orchestrator.Event) {})
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL 18") {
		t.Fatalf("%v (%s)", err, url)
	}
}

// The record of a restored controller says "stop", and the upgrade is long done.
func TestUpgradeStaleStop(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	st := upgState(t, s)
	st.From, st.To, st.Phase, st.Step, st.StepAt, st.Primary, st.KeptReplica = 18, 19, upgradeBusy, stepStop, s.now(), "pg-node2", "pg-node1"
	st.Bridge, st.Error = "pgforge/postgres:18-to-19", "held"
	if err := s.putUpgradeState(context.Background(), "main", "ops", st); err != nil {
		t.Fatal(err)
	}
	for n := range u.majors {
		u.majors[n] = 19
	}
	w.calls = nil
	j := upgStep(t, url, "/continue", "", 202)
	if e, _ := j["error"].(string); !strings.Contains(e, "older than the servers") || len(w.calls) != 0 || len(w.up) != 3 || upgState(t, s).Phase != upgradeBusy {
		t.Fatalf("%v %v", j["error"], w.calls)
	}
}

func TestUpgradeDownLetsTheDRSiteTakeOver(t *testing.T) {
	_, _, s, _ := upgradeServer(t)
	ctx := context.Background()
	if err := s.putUpgradeState(ctx, "main", "ops", &UpgradeState{From: 18, To: 19, Phase: upgradeBusy, Step: stepStart, Error: "x"}); err != nil {
		t.Fatal(err)
	}
	for kind, ok := range map[string]bool{"dr-fence": true, "dr-promote": true, "etcd-members": true, "apply": false, "node-replace": false, "restart": false} {
		if err := s.refuseDuringUpgrade(ctx, jobStart{kind: kind, cluster: "main", slots: []string{"main"}}); (err == nil) != ok {
			t.Errorf("%s: %v", kind, err)
		}
	}
}

func TestUpgradeRollbackAfterFailoverKeepsTheNewestRows(t *testing.T) {
	w, _, _, url := upgradeServer(t)
	rehearse(t, url, "19")
	upgStep(t, url, "", `{"to":19}`, 202)
	w.mu.Lock()
	w.leader, w.calls = "pg-node3", nil
	w.mu.Unlock()
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if !slices.Contains(w.calls, "keep pg-node2") || !slices.Contains(w.calls, "keep pg-node3") {
		t.Fatal(w.calls)
	}
}

// failingStarts is a log that gets a new failed start at every look.
func failingStarts(message string) func(node string, n int) *agent.StartLog {
	return func(_ string, n int) *agent.StartLog {
		l := &agent.StartLog{}
		for i := range n + 4 { // four are older than this start
			l.Failures = append(l.Failures, agent.StartFailure{At: strconv.Itoa(i), Message: message})
		}
		return l
	}
}

func quickStartWatch(t *testing.T) {
	t.Helper()
	every, fails, limit := orchestrator.StartLookEvery, orchestrator.StartFailsFor, upgradeStartLimit
	orchestrator.StartLookEvery, orchestrator.StartFailsFor, upgradeStartLimit = 5*time.Millisecond, 20*time.Millisecond, 20*time.Second
	t.Cleanup(func() {
		orchestrator.StartLookEvery, orchestrator.StartFailsFor, upgradeStartLimit = every, fails, limit
	})
}

func TestUpgradeShowsWhyPostgresDoesNotStart(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	quickStartWatch(t)
	const why = "FATAL: could not map anonymous shared memory"
	u.starts = failingStarts(why)
	u.hook = func(call string) {
		if call == "up pg-node2" {
			w.mu.Lock()
			w.neverLeads = "pg-node2"
			w.mu.Unlock()
		}
	}
	began := time.Now()
	j := upgStep(t, url, "", `{"to":19}`, 202)
	e, _ := j["error"].(string)
	if !strings.Contains(e, why) || !strings.Contains(e, "does not start") || time.Since(began) > 10*time.Second {
		t.Fatalf("%s: %q", time.Since(began), e)
	}
	st := upgState(t, s)
	if can := st.can(false); st.Phase != upgradeBusy || st.Step != stepStart || !can.Continue || !can.Rollback || !strings.Contains(st.Error, why) {
		t.Fatalf("%+v", st)
	}
	w.mu.Lock()
	w.neverLeads, u.starts, u.hook = "", nil, nil
	w.mu.Unlock()
	if j := upgStep(t, url, "/continue", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
}

// Old failures in the log, or one that passes, do not cut off a slow start.
func TestStartWatchWaitsForASlowStart(t *testing.T) {
	quickStartWatch(t)
	n := 0
	log := startLogFunc(func() (*agent.StartLog, error) {
		n++
		return failingStarts("FATAL: x")("", min(n, 2)), nil
	})
	var shown []string
	w := orchestrator.WatchStart(context.Background(), log, "pg-node1", orchestrator.StartFailsFor, func(_, _ string, _ orchestrator.Status, f string, a ...any) {
		shown = append(shown, fmt.Sprintf(f, a...))
	})
	for range 20 {
		time.Sleep(orchestrator.StartLookEvery)
		if err := w.Look(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(shown) != 1 || !strings.Contains(w.Said(), "FATAL: x") {
		t.Fatalf("%v, %s", shown, w.Said())
	}
	if orchestrator.WatchStart(context.Background(), okNode{}, "x", time.Second, nil).Look(context.Background()) != nil {
		t.Fatal("an older agent stops the wait")
	}
}

type startLogFunc func() (*agent.StartLog, error)

func (f startLogFunc) PostgresStartLog(context.Context) (*agent.StartLog, error) { return f() }

func TestUpgradeRollbackWithADeadServer(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	if j := upgStep(t, url, "", `{"to":19}`, 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	leader := "pg-node2"
	dcsLeader = func(context.Context, *orchestrator.Conn, *spec.Cluster) (string, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		return leader, nil
	}
	set := func(f func()) { w.mu.Lock(); defer w.mu.Unlock(); f() }
	set(func() { u.off["pg-node2"], w.calls = true, nil })
	try := func(path, body, want string) {
		t.Helper()
		j := upgStep(t, url, path, body, 202)
		if e, _ := j["error"].(string); want == "" && e != "" || !strings.Contains(e, want) {
			t.Fatalf("%q lacks %q", e, want)
		}
	}
	const without = `{"without":["pg-node2"]}`

	// It may still lead: nothing is stopped.
	try("/rollback", "", "pg-node2: it does not answer")
	try("/rollback", "", "holds the leader key")
	set(func() { leader = ""; u.patroni["pg-node2"] = true })
	try("/rollback", "", "Its Patroni runs")
	set(func() { u.patroni["pg-node2"] = false })
	try("/rollback", "", `write pg-node2 in "Go on without"`)
	if st := upgState(t, s); slices.ContainsFunc(w.calls, func(c string) bool { return strings.HasPrefix(c, "stop") }) || st.Phase != upgradeDone {
		t.Fatalf("%v %+v", w.calls, st)
	}

	// Left out, but it takes the key once the others are stopped.
	set(func() { leader = "pg-node2" })
	try("/rollback", without, "turn the server off")
	if st := upgState(t, s); st.Phase != upgradeBack || st.Step != stepStop || slices.Contains(w.calls, "up pg-node1") {
		t.Fatalf("%v %+v", w.calls, st)
	}
	set(func() { leader = "" })
	try("/continue", without, "")
	if st := upgState(t, s); st.Phase != upgradeWentBack || slices.Contains(w.calls, "stop pg-node2") {
		t.Fatalf("%v %+v", w.calls, st)
	}
}

// The server goes off between the check and the stop.
func TestUpgradeRollbackLosesAServerOnTheWay(t *testing.T) {
	w, u, s, url := upgradeServer(t)
	rehearse(t, url, "19")
	upgStep(t, url, "", `{"to":19}`, 202)
	u.hook = func(call string) {
		if call == "stopping pg-node1" {
			w.mu.Lock()
			u.off["pg-node2"] = true
			w.mu.Unlock()
		}
	}
	j := upgStep(t, url, "/rollback", "", 202)
	if e, _ := j["error"].(string); !strings.Contains(e, `Write pg-node2 in "Go on without"`) || !slices.Contains(w.calls, "stop pg-node3") {
		t.Fatalf("%v %v", j["error"], w.calls)
	}
	u.hook = nil
	if j := upgStep(t, url, "/continue", `{"without":["pg-node2"]}`, 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if st := upgState(t, s); st.Phase != upgradeWentBack {
		t.Fatalf("%+v", st)
	}
}
