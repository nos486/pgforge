package controller

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/store"
	"gopkg.in/yaml.v3"
)

// The periods come from the stored versions, and begin with the promotion, not
// with the failback that stores the old site's new role.
func TestSitesAway(t *testing.T) {
	ctx := context.Background()
	st, _ := store.Open(t.TempDir())
	defer st.Close()
	s := &Server{Store: st}
	raw, _ := os.ReadFile("../../examples/standard.yaml")
	c, _, err := parseSpec(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	other := *c
	other.Name = "other"
	version := 0
	put := func(standby bool) time.Time {
		t.Helper()
		v := *c
		if standby {
			v = *asStandbySite(c, &other)
		}
		b, err := yaml.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		before := time.Now()
		if version, err = st.PutCluster(ctx, c.Name, string(b), version, "me", "test"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
		return before
	}
	audit := func(action, target string) time.Time {
		t.Helper()
		if err := st.Audit(ctx, "me", action, target, "x"); err != nil {
			t.Fatal(err)
		}
		at := time.Now()
		time.Sleep(5 * time.Millisecond)
		return at
	}
	periods := func() []siteAway {
		t.Helper()
		l, err := s.sitesAway(ctx, c.Name)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}

	put(false)
	put(false)
	if l := periods(); len(l) != 0 || !archiveUnbroken(l, time.Unix(0, 0)) {
		t.Fatalf("a cluster that never changed its role: %v", l)
	}
	audit("dr-promote.start", "other-one") // the filter of the audit log is a substring
	promoted := audit("dr-promote.start", "other")
	audit("dr-promote.start", "another")
	audit("dr-failback.start", c.Name)
	stored := put(true)
	put(true) // an Apply of the DR site
	l := periods()
	if len(l) != 1 || l[0].To != nil || l[0].From.After(promoted) || promoted.Sub(l[0].From) > 5*time.Second || !l[0].From.Before(stored) {
		t.Fatalf("promoted %s: %v", promoted, l)
	}
	if archiveUnbroken(l, time.Now().Add(time.Hour)) {
		t.Fatal("the site does not have the role")
	}
	back := put(false)
	put(false)
	l = periods()
	if len(l) != 1 || l[0].To == nil || l[0].To.Before(back) || !archiveUnbroken(l, back.Add(time.Minute)) || archiveUnbroken(l, back.Add(-time.Minute)) {
		t.Fatalf("back %s: %v", back, l)
	}
	// Without an entry of its own the stored version counts; the old promotion does not.
	stored = put(true)
	if l = periods(); len(l) != 2 || l[1].From.Before(stored) || l[1].To != nil {
		t.Fatalf("stored %s: %v", stored, l)
	}
}

func TestRefuseAway(t *testing.T) {
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	h := func(n int) time.Time { return base.Add(time.Duration(n) * time.Hour) }
	p := func(n int) *time.Time { x := h(n); return &x }
	at := func(n int) agent.PITRTarget {
		return agent.PITRTarget{Type: agent.TargetTime, Time: h(n).Format(time.RFC3339)}
	}
	latest := agent.PITRTarget{Type: agent.TargetLatest}
	twice := []siteAway{{h(10), p(20)}, {h(30), p(40)}}
	for _, c := range []struct {
		name   string
		away   []siteAway
		t      agent.PITRTarget
		backup int // started; it takes an hour
		ok     bool
	}{
		{"no DR site", nil, latest, 1, true},
		{"before the first", twice, at(9), 1, true},
		{"in the first", twice, at(15), 1, false},
		{"after the first, old backup", twice, at(25), 1, false},
		{"after the first, backup of the wrong branch", twice, at(25), 15, false},
		{"after the first, new backup", twice, at(25), 21, true},
		{"in the second", twice, at(35), 21, false},
		{"now, new backup", twice, latest, 41, true},
		{"now, old backup", twice, latest, 21, false},
		{"an LSN after an old backup", twice, agent.PITRTarget{Type: agent.TargetLSN, LSN: "1/0"}, 21, false},
		{"a restore point with its time", twice, agent.PITRTarget{Type: agent.TargetName, Name: "x", NamedAt: h(28).Format(time.RFC3339)}, 21, true},
		{"a restore point without one", twice, agent.PITRTarget{Type: agent.TargetName, Name: "x"}, 21, false},
		{"still away, before", []siteAway{{From: h(10)}}, at(9), 1, true},
		{"still away, now", []siteAway{{From: h(10)}}, latest, 1, false},
	} {
		chk := &agent.PITRCheck{OK: true, Backup: &agent.PITRBackup{Label: "b", Started: h(c.backup), Stopped: h(c.backup + 1)}}
		refuseAway(chk, c.t, c.away)
		if chk.OK != c.ok || (len(chk.Problems) == 0) != c.ok {
			t.Errorf("%s: %v %v", c.name, chk.OK, chk.Problems)
		}
	}
	refuseAway(&agent.PITRCheck{}, latest, twice) // no backup at all
}

// The check of the panel and the restore itself both refuse.
func TestPITRRefusesAway(t *testing.T) {
	w, s, ts := pitrServer(t)
	ctx := context.Background()
	w.check.Backup.Started, w.check.Backup.Stopped = time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour)
	row, err := s.Store.GetCluster(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	c, _, _ := parseSpec(strings.NewReader(row.Spec))
	other := *c
	other.Name = "other"
	b, _ := yaml.Marshal(asStandbySite(c, &other))
	if _, err := s.Store.PutCluster(ctx, "main", string(b), row.Version, "me", "away"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store.PutCluster(ctx, "main", row.Spec, row.Version+1, "me", "back"); err != nil {
		t.Fatal(err)
	}
	u := ts.URL + "/api/v1/clusters/main/pitr/"
	reason := map[string]string{"X-PGForge-Reason": "x"}
	if _, out := req(t, "POST", u+"check", []byte(`{"type":"latest"}`), nil); out["ok"] != false {
		t.Fatalf("%v", out)
	}
	if resp, out := req(t, "POST", u+"side", []byte(`{"target":{"type":"latest"}}`), reason); resp.StatusCode != 422 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	w.mu.Lock()
	w.check.Backup.Started, w.check.Backup.Stopped = time.Now().Add(time.Second), time.Now().Add(time.Minute)
	w.mu.Unlock()
	if _, out := req(t, "POST", u+"check", []byte(`{"type":"latest"}`), nil); out["ok"] != true {
		t.Fatalf("%v", out)
	}
}
