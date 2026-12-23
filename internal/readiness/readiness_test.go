package readiness

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/advisor"
	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/chaos"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
)

var now = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func before(d time.Duration) time.Time { return now.Add(-d) }

// good is a cluster on which every check passes or does not apply.
func good(t *testing.T) *Evidence {
	t.Helper()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Backup.Repo2 = spec.Repo2{Type: spec.Repo2S3, Endpoint: "s3.example:443"}
	c.Monitoring.WebhookURL = "https://chat.example/hook"
	fin, archived, rto := before(24*time.Hour), before(time.Minute), 12.0
	e := &Evidence{Cluster: c, Version: 3, Now: now,
		Patroni: Got(&patroni.Cluster{Members: []patroni.Member{
			{Name: "pg-node1", Role: "leader", State: "running"},
			{Name: "pg-node2", Role: "quorum_standby", State: "streaming", Lag: json.RawMessage("0")},
			{Name: "pg-node3", Role: "replica", State: "streaming", Lag: json.RawMessage("2048")}}}),
		BackupState: Got(&agent.BackupState{Last: map[string]*agent.BackupRun{agent.KindRestoreTest: {OK: true, Finished: &fin}}}),
		Backups: Got([]BackupSet{{Repo: 1, Type: "full", Finished: before(5 * time.Hour)},
			{Repo: 2, Type: "full", Finished: before(4 * time.Hour)}}),
		WAL:   Got(&agent.WALReport{ArchiveMode: "on", Archiver: agent.WALArchiver{ArchivedCount: 9, LastArchivedTime: &archived}}),
		Disks: map[string]Known[*agent.DiskGuardState]{}, Facts: map[string]Known[agent.Facts]{},
		Certs:            map[string]Known[[]Cert]{InternalCA: Got([]Cert{{DaysLeft: 3000, OK: true}})},
		Alerts:           Got(Alerts{}),
		Drift:            Got(&pgconfig.DriftReport{Version: 3, CheckedAt: before(time.Minute)}),
		Rollout:          Got(Rollout{Applied: 3, LastOK: true}),
		Tuning:           Got([]advisor.Suggestion{{Level: "suggest"}}),
		Drills:           Got([]chaos.Report{{Status: chaos.StatusStopped, Started: before(time.Hour)}, {Status: chaos.StatusPassed, Started: before(48 * time.Hour), RTOSeconds: &rto}}),
		ClientProbe:      Got(ClientProbe{At: before(10 * time.Second), OK: true}),
		DRSites:          Got([]string{"dr"}),
		ControllerBackup: Got(ControllerBackup{Configured: true, Last: before(10 * time.Hour), Copies: 2}),
		Conversions:      Got([]string{}),
	}
	for _, s := range c.Servers {
		e.Disks[s.Name] = Got(&agent.DiskGuardState{WAL: &agent.WALLocation{}, Paths: []agent.FSUsage{{Path: "/app", UsedRatio: .4}}})
		e.Facts[s.Name] = Got(agent.Facts{CPUs: 16, MemTotalMB: 64000, Watchdog: true})
		e.Certs[s.Name] = Got([]Cert{{Node: s.Name, Path: "/app/tls/server.crt", DaysLeft: 200, OK: true}})
	}
	return e
}

func item(t *testing.T, r Report, id string) Item {
	t.Helper()
	i := slices.IndexFunc(r.Items, func(x Item) bool { return x.ID == id })
	if i < 0 {
		t.Fatalf("no check %q", id)
	}
	return r.Items[i]
}

func TestGoodCluster(t *testing.T) {
	r := Evaluate(good(t))
	for _, i := range r.Items {
		if i.Status == Fail || i.Status == Unknown {
			t.Errorf("%s: %s %s", i.ID, i.Status, i.Summary)
		}
	}
	if r.Verdict != Ready || r.Score != 100 {
		t.Fatalf("%s %d", r.Verdict, r.Score)
	}
}

// Without any evidence a check may only answer from the spec.
func TestNoEvidenceNeverPasses(t *testing.T) {
	g := good(t)
	r := Evaluate(&Evidence{Cluster: g.Cluster, Version: 3, Now: now})
	fromSpec := []string{"ha.any_server", "ha.watchdog", "backup.encrypted", "monitoring.delivery", "config.profile", "security.encrypted_connections", "config.maintenance_window"}
	for _, i := range r.Items {
		if i.Status == Pass && !slices.Contains(fromSpec, i.ID) {
			t.Errorf("%s passes without evidence: %s", i.ID, i.Summary)
		}
		if i.Status == Fail {
			t.Errorf("%s fails without evidence: %s", i.ID, i.Summary)
		}
	}
	if r.Verdict != NotVerified {
		t.Fatalf("verdict %s", r.Verdict)
	}
}

func TestChecks(t *testing.T) {
	old := func(repo int, typ string, age time.Duration) BackupSet {
		return BackupSet{Repo: repo, Type: typ, Finished: before(age)}
	}
	pat := func(e *Evidence) *patroni.Cluster { c, _ := e.Patroni.Get(); return c }
	down := errors.New("connection refused")
	cases := []struct {
		name, id string
		change   func(*Evidence)
		want     Status
		text     string
	}{
		{"old backup", "backup.recent", func(e *Evidence) { e.Backups = Got([]BackupSet{old(1, "full", 30*time.Hour)}) }, Fail, "30 hours ago"},
		{"old full", "backup.recent", func(e *Evidence) {
			e.Backups = Got([]BackupSet{old(1, "full", 9*24*time.Hour), old(1, "diff", time.Hour)})
		}, Fail, "full backup"},
		{"only damaged", "backup.recent", func(e *Evidence) {
			e.Backups = Got([]BackupSet{{Repo: 1, Type: "full", Finished: before(time.Hour), Damaged: true}})
		}, Fail, "no usable"},
		{"repo down", "backup.recent", func(e *Evidence) { e.Backups = Missing[[]BackupSet](down) }, Unknown, "connection refused"},
		{"archive fails", "backup.archiving", func(e *Evidence) {
			w, _ := e.WAL.Get()
			f := before(time.Second)
			w.Archiver.FailedCount, w.Archiver.LastFailedTime = 3, &f
		}, Fail, "fails"},
		{"wal gap", "backup.archiving", func(e *Evidence) {
			st, _ := e.BackupState.Get()
			until := before(5 * time.Hour)
			st.Archive = map[string]*agent.ArchiveGap{"1": {Missing: 7, Until: &until}}
		}, Fail, "7 change log files are missing on the backup server since the last backup, because it was away for too long. A restore works up to 5 hours ago"},
		{"wal dropped now", "backup.archiving", func(e *Evidence) {
			st, _ := e.BackupState.Get()
			at := before(3 * time.Hour)
			st.Archive = map[string]*agent.ArchiveGap{"1": {Newest: &at}}
		}, Fail, "3 hours ago"},
		{"wal gap in repo2", "backup.second_copy", func(e *Evidence) {
			st, _ := e.BackupState.Get()
			st.Archive = map[string]*agent.ArchiveGap{"1": {}, "2": {Missing: 2}}
		}, Fail, "2 change log files are missing on s3.example"},
		{"sample restored", "backup.restore_tested", func(e *Evidence) {
			st, _ := e.BackupState.Get()
			st.Last[agent.KindRestoreTest].Mode = spec.RestoreTestSample
		}, Pass, "A sample"},
		{"archived but the backup server is away", "backup.archiving", func(e *Evidence) { e.BackupState = Missing[*agent.BackupState](down) }, Unknown, "connection refused"},
		{"second site away", "dr.second_site", func(e *Evidence) {
			e.Cluster.DR.SiteSlot, e.Cluster.DR.SlotName = true, spec.DefaultDRSlot
			w, _ := e.WAL.Get()
			w.Slots = []agent.WALSlot{{Name: spec.DefaultDRSlot}}
		}, Fail, "not connected"},
		{"archive unproven", "backup.archiving", func(e *Evidence) { w, _ := e.WAL.Get(); w.Archiver = agent.WALArchiver{} }, Unknown, "no proof"},
		{"no repo2", "backup.second_copy", func(e *Evidence) { e.Cluster.Backup.Repo2 = spec.Repo2{} }, Fail, "No backup outside this server: every backup is only on repo"},
		{"empty repo2", "backup.second_copy", func(e *Evidence) { e.Backups = Got([]BackupSet{old(1, "full", time.Hour)}) }, Fail, "s3.example"},
		{"minio on repo", "backup.second_copy", func(e *Evidence) {
			e.Cluster.Backup.Repo2.Type = spec.Repo2MinIO
			for i := range e.Cluster.Servers {
				if e.Cluster.Servers[i].Name == "repo" {
					e.Cluster.Servers[i].Roles = append(e.Cluster.Servers[i].Roles, spec.RoleMinIO)
				}
			}
		}, Fail, "same server"},
		{"never restored", "backup.restore_tested", func(e *Evidence) { e.BackupState = Got(&agent.BackupState{}) }, Fail, "ever tested"},
		{"member down", "ha.members", func(e *Evidence) { pat(e).Members[2].State = "stopped" }, Fail, "pg-node3"},
		{"no leader", "ha.members", func(e *Evidence) { pat(e).Members[0].Role = "replica" }, Fail, "no primary"},
		{"replicas behind", "ha.standby_ready", func(e *Evidence) {
			pat(e).Members[1].Lag, pat(e).Members[2].Lag = json.RawMessage("99999999"), json.RawMessage("99999999")
		}, Fail, "If pg-node1 fails, no replica"},
		{"lag unknown", "ha.standby_ready", func(e *Evidence) {
			pat(e).Members[1].Lag, pat(e).Members[2].Lag = json.RawMessage(`"unknown"`), nil
		}, Unknown, "pg-node2, pg-node3"},
		{"paused", "ha.standby_ready", func(e *Evidence) { pat(e).Pause = true }, Fail, "paused"},
		{"clients cannot write", "ha.clients", func(e *Evidence) { e.ClientProbe = Got(ClientProbe{At: now}) }, Fail, "failed"},
		{"old probe", "ha.clients", func(e *Evidence) { e.ClientProbe = Got(ClientProbe{At: before(time.Hour), OK: true}) }, Unknown, "60 minutes"},
		{"one LB", "ha.any_server", func(e *Evidence) {
			e.Cluster.Servers = slices.DeleteFunc(e.Cluster.Servers, func(s spec.Server) bool { return s.Name == "lb-b" })
		}, Fail, "lb-a (applications lose their address)"},
		{"one promotable", "ha.any_server", func(e *Evidence) {
			e.Cluster.Servers[1].NoFailover, e.Cluster.Servers[2].NoFailover = true, true
		}, Fail, "pg-node1 (no other database server"},
		{"two etcd", "ha.any_server", func(e *Evidence) { e.Cluster.Servers[2].Roles = []spec.Role{spec.RoleDB} }, Fail, "too few etcd"},
		{"only a weak replica is left", "ha.any_server", func(e *Evidence) {
			e.Cluster.Servers[1].NoFailover, e.Cluster.Servers[2].WeakNetwork = true, true
		}, Fail, "pg-node1 (no other database server"},
		{"only a weak replica is ready", "ha.standby_ready", func(e *Evidence) {
			e.Cluster.Servers[2].WeakNetwork = true
			pat(e).Members[1].State = "stopped"
		}, Fail, "If pg-node1 fails, no replica"},
		{"weak replica reads the archive", "ha.members", func(e *Evidence) {
			e.Cluster.Servers[2].WeakNetwork = true
			pat(e).Members[2].State = "in archive recovery"
		}, Pass, "pg-node3 catches up"},
		{"replica reads the archive", "ha.members", func(e *Evidence) { pat(e).Members[2].State = "in archive recovery" }, Fail, "pg-node3 (it catches up"},
		{"no drill", "ha.failover_tested", func(e *Evidence) { e.Drills = Got([]chaos.Report{}) }, Fail, "No failover drill"},
		{"failed drill", "ha.failover_tested", func(e *Evidence) { l, _ := e.Drills.Get(); l[1].Status = chaos.StatusFailed }, Fail, "failed"},
		{"async", "ha.no_data_loss", func(e *Evidence) { e.Cluster.Replication.SynchronousMode = "off" }, Fail, "asynchronous"},
		{"sync degraded", "ha.no_data_loss", func(e *Evidence) { pat(e).Members[1].Role = "replica" }, Fail, "no synchronous replica"},
		{"no watchdog", "ha.watchdog", func(e *Evidence) {
			e.Cluster.Replication.Watchdog = "automatic"
			e.Facts["pg-node2"] = Got(agent.Facts{})
		}, Fail, "pg-node2"},
		{"no delivery", "monitoring.delivery", func(e *Evidence) { e.Cluster.Monitoring = spec.Monitoring{EmailTo: []string{"a@b"}} }, Fail, "not sent"},
		{"critical alert", "monitoring.critical", func(e *Evidence) { e.Alerts = Got(Alerts{Firing: 2, Critical: 1}) }, Fail, "1 critical alert is"},
		{"controller alert", "monitoring.critical", func(e *Evidence) { e.Alerts = Got(Alerts{Controller: 1}) }, Fail, "about the controller"},
		{"full disk", "capacity.disk", func(e *Evidence) {
			e.Disks["repo"] = Got(&agent.DiskGuardState{Paths: []agent.FSUsage{{Path: "/a", UsedRatio: .2}, {Path: "/b", UsedRatio: .9}}})
		}, Fail, "repo (/b, 90% used)"},
		{"one disk unread", "capacity.disk", func(e *Evidence) { e.Disks["repo"] = Missing[*agent.DiskGuardState](down) }, Unknown, "repo"},
		{"wal on the data disk", "capacity.wal_disk", func(e *Evidence) {
			e.Disks["pg-node2"] = Got(&agent.DiskGuardState{WAL: &agent.WALLocation{InData: true, OtherDisk: true}})
		}, Fail, "pg-node2"},
		{"small server", "capacity.hardware", func(e *Evidence) { e.Facts["pg-node1"] = Got(agent.Facts{CPUs: 2, MemTotalMB: 4000}) }, Fail, "pg-node1 (2 CPU"},
		{"tuning", "capacity.tuning", func(e *Evidence) { e.Tuning = Got([]advisor.Suggestion{{Level: "warning"}}) }, Fail, "1 warning"},
		{"lab", "config.profile", func(e *Evidence) { e.Cluster.Profile = spec.ProfileLab }, Fail, "lab"},
		{"not applied", "config.applied", func(e *Evidence) { e.Rollout = Got(Rollout{Applied: 2, LastOK: true}) }, Fail, "run version 2"},
		{"adopted", "config.applied", func(e *Evidence) { e.Rollout = Got(Rollout{}) }, Unknown, "recorded"},
		{"drifted", "config.drift", func(e *Evidence) { d, _ := e.Drift.Get(); d.Items = make([]pgconfig.DriftItem, 2) }, Fail, "2 things differ"},
		{"drift partly read", "config.drift", func(e *Evidence) { d, _ := e.Drift.Get(); d.Errors = []string{"x"} }, Unknown, "1 part"},
		{"drift of old version", "config.drift", func(e *Evidence) { d, _ := e.Drift.Get(); d.Version = 2 }, Unknown, "out of date"},
		{"pending restart", "config.restart", func(e *Evidence) { pat(e).Members[1].PendingRestart = true }, Fail, "pg-node2"},
		{"expiring", "security.certificates", func(e *Evidence) { e.Certs["repo"] = Got([]Cert{{Path: "a.crt", DaysLeft: 5}}) }, Fail, "repo a.crt (5 days left)"},
		{"certs unread", "security.certificates", func(e *Evidence) { delete(e.Certs, "repo") }, Unknown, "repo"},
		{"no TLS", "security.encrypted_connections", func(e *Evidence) { e.Cluster.ExtraHBA = []string{"host app app 10.1.0.0/16 scram-sha-256"} }, Fail, "10.1.0.0/16"},
		{"controller copy lost", "controller.backup", func(e *Evidence) {
			e.ControllerBackup = Got(ControllerBackup{Configured: true, Last: before(time.Hour)})
		}, Fail, "only on the controller"},
		{"controller restarted", "controller.backup", func(e *Evidence) {
			e.ControllerBackup = Got(ControllerBackup{Configured: true, Last: before(time.Hour), Copies: -1})
		}, Unknown, "restarted"},
		{"DR drill missing", "dr.drill", func(e *Evidence) {
			e.Cluster.DR.StandbyOf = &spec.StandbyOf{Cluster: "main"}
			e.DRDrill = Got[*DRDrill](nil)
		}, Fail, "No DR drill"},
		{"DR site backups", "backup.recent", func(e *Evidence) { e.Cluster.DR.StandbyOf = &spec.StandbyOf{Cluster: "main"} }, NotApplicable, "promoted"},
	}
	for _, tc := range cases {
		e := good(t)
		tc.change(e)
		got := item(t, Evaluate(e), tc.id)
		if got.Status != tc.want || !strings.Contains(got.Summary, tc.text) {
			t.Errorf("%s: %s %q, want %s with %q", tc.name, got.Status, got.Summary, tc.want, tc.text)
		}
	}
}

func TestVerdictAndScore(t *testing.T) {
	mk := func(l Level, st Status) Check {
		return Check{ID: string(l) + string(st), Level: l, Area: AreaHA, Eval: func(*Evidence) Result { return Result{Status: st} }}
	}
	e := &Evidence{Cluster: &spec.Cluster{}, Now: now}
	cases := []struct {
		checks  []Check
		verdict Verdict
		score   int
	}{
		{[]Check{mk(Critical, Pass), mk(Critical, Fail), mk(Critical, Unknown)}, NotReady, 33},
		{[]Check{mk(Critical, Pass), mk(Critical, Unknown), mk(Important, Fail)}, NotVerified, 41},
		{[]Check{mk(Critical, Pass), mk(Important, Unknown)}, NearlyReady, 71},
		{[]Check{mk(Critical, Pass), mk(Advice, Fail), mk(Important, NotApplicable)}, Ready, 90},
		{[]Check{mk(Critical, Pass), mk(Critical, "")}, NotVerified, 50}, // a forgotten status is not a pass
	}
	for i, c := range cases {
		if r := evaluate(c.checks, e); r.Verdict != c.verdict || r.Score != c.score {
			t.Errorf("case %d: %s %d", i, r.Verdict, r.Score)
		}
	}
	r := evaluate([]Check{mk(Advice, Fail), mk(Critical, Pass), mk(Critical, Unknown), mk(Critical, Fail)}, e)
	var ids []string
	for _, i := range r.Items {
		ids = append(ids, i.ID)
	}
	if got := strings.Join(ids, " "); got != "criticalfail advicefail criticalunknown criticalpass" {
		t.Errorf("order: %s", got)
	}
}

func TestParseBackups(t *testing.T) {
	l, err := ParseBackups(json.RawMessage(`[{"name":"main","backup":[
	  {"type":"full","error":false,"database":{"id":1,"repo-key":1},"timestamp":{"start":90,"stop":100}},
	  {"type":"diff","error":true,"database":{"id":1,"repo-key":2},"timestamp":{"start":190,"stop":200}},
	  {"type":"incr","timestamp":{"start":290,"stop":300}}]}]`))
	if err != nil || len(l) != 3 || l[0].Repo != 1 || l[1].Repo != 2 || !l[1].Damaged || l[2].Repo != 1 || l[2].Finished.Unix() != 300 {
		t.Fatalf("%v %+v", err, l)
	}
	if _, err := ParseBackups(json.RawMessage(`{`)); err == nil {
		t.Fatal("bad JSON must not look like an empty repository")
	}
}

func TestNoMaintenanceWindow(t *testing.T) {
	g := good(t)
	g.Cluster.Maintenance.Windows = nil
	r := Evaluate(g)
	for _, i := range r.Items {
		if i.ID == "config.maintenance_window" {
			if i.Status != Fail || i.Fix.Page != "overview" {
				t.Fatalf("%+v", i)
			}
			if r.Verdict != NearlyReady {
				t.Fatalf("verdict %s", r.Verdict)
			}
			return
		}
	}
	t.Fatal("check missing")
}
