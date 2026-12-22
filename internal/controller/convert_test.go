package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

// convertDB is a conversion of two ranges behind the fake agents.
type convertDB struct {
	phase   string
	copies  int
	applied []int // changes each apply round finds
	locks   int   // swaps that fail with a lock timeout
	indexes int   // index steps before the last one
	parents bool  // the table has foreign keys
	fail    string
	blocked bool
}

func (n browseFake) ConvertPlan(_ context.Context, r agent.ConvertRequest) (*agent.ConvertPlan, error) {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	p := &agent.ConvertPlan{NeedBytes: 10 << 30, Chunks: 2, Ranges: true, Blocked: n.db.conv.blocked}
	p.Facts.Rows = 100
	if n.db.conv.parents {
		p.Facts.ForeignKeys = []agent.ConvertDef{{Name: "fk"}}
	}
	if n.db.conv.phase != "" {
		p.Facts.State = &agent.ConvertState{Phase: n.db.conv.phase}
	}
	return p, nil
}

func (n browseFake) StartConvertStep(_ context.Context, r agent.ConvertRequest) (*agent.TableOpRun, error) {
	n.db.log(n.name + " convert " + r.Step)
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	c := &n.db.conv
	if c.fail == r.Step {
		return nil, errors.New("out of luck")
	}
	out := ""
	switch r.Step {
	case "start":
		c.phase = "copy"
	case "copy":
		if c.copies++; c.copies == 3 {
			c.phase = "index"
		}
		out = fmt.Sprintf(`{"copied_to": "2026-01-0%d", "rows": %d, "phase": %q}`, c.copies, c.copies*30, c.phase)
	case "index":
		if out = fmt.Sprint(c.indexes); c.indexes == 0 {
			c.phase = "apply"
		}
		c.indexes--
	case "apply":
		out = "0"
		if len(c.applied) > 0 {
			out, c.applied = fmt.Sprint(c.applied[0], "\n", c.applied[0]), c.applied[1:]
		}
	case "swap":
		if c.locks > 0 {
			c.locks--
			return &agent.TableOpRun{Error: []string{"canceling statement due to lock timeout", "deadlock detected"}[c.locks%2]}, nil
		}
		c.phase, out = "", "12\nm_old"
	case "cancel":
		c.phase = ""
	}
	return &agent.TableOpRun{ID: "1", Output: out}, nil
}

func TestBrowserConvert(t *testing.T) {
	old := lockRetry
	lockRetry = 0
	t.Cleanup(func() { lockRetry = old })
	s, db, u := browserServer(t)
	s.BackupPoll = time.Millisecond
	send := func(action string, want int) Job {
		t.Helper()
		r, out := req(t, "POST", u+"/convert", []byte(`{"database": "shop", "schema": "public", "table": "m", "time_column": "at", "interval": "7 days", "action": "`+action+`"}`), why)
		if r.StatusCode != want {
			t.Fatalf("%s: %d %v", action, r.StatusCode, out)
		}
		if want != 202 {
			return Job{}
		}
		return waitBrowserJob(t, s, out["job"].(string))
	}
	steps := func() string {
		var out []string
		for _, l := range strings.Split(db.text(), "\n") {
			if f := strings.Split(l, " convert "); len(f) == 2 {
				out = append(out, f[1])
			}
		}
		db.mu.Lock()
		db.calls = nil
		db.mu.Unlock()
		return strings.Join(out, " ")
	}
	send("continue", 422) // nothing to continue
	send("nonsense", 400)
	db.conv = convertDB{applied: []int{20000, 5}, locks: 2}
	if j := send("start", 202); j.Error != "" {
		t.Fatal(j.Error)
	}
	if got := steps(); got != "start copy copy copy index apply apply swap apply swap apply swap" {
		t.Errorf("steps: %s", got)
	}

	// The archive falls behind while the indexes are built: the next one waits.
	db.conv = convertDB{phase: "index", indexes: 2, parents: true}
	db.queue = []int64{1 << 30, 15 << 30, 12 << 30, 2 << 30}
	if j := send("continue", 202); j.Error != "" || steps() != "index index index apply swap validate" || !strings.Contains(fmt.Sprint(j.Events), "waiting: 15.0 GB of WAL are queued") {
		t.Errorf("with a full archive queue: %q %v", j.Error, j.Events)
	}

	// Changes that never end stop the job, not the table.
	db.conv = convertDB{phase: "apply"}
	for range convertRounds + 2 {
		db.conv.applied = append(db.conv.applied, 20000)
	}
	if j := send("continue", 202); !strings.Contains(j.Error, "quieter time") || strings.Contains(steps(), "swap") {
		t.Errorf("endless changes: %q", j.Error)
	}

	// A failure keeps the state; continuing starts where it was.
	db.conv = convertDB{fail: "index"}
	if j := send("start", 202); !strings.Contains(j.Error, "out of luck") || !strings.Contains(j.Error, "continue or cancel") {
		t.Errorf("error: %q", j.Error)
	}
	steps()
	db.conv.fail = ""
	if j := send("continue", 202); j.Error != "" || steps() != "index apply swap" {
		t.Errorf("continue: %q", j.Error)
	}
	db.conv = convertDB{phase: "copy"}
	if j := send("cancel", 202); j.Error != "" || steps() != "cancel" {
		t.Errorf("cancel: %q", j.Error)
	}

	// No space on one replica: refused before anything starts.
	db.mu.Lock()
	db.avail = 12 << 30
	db.mu.Unlock()
	r, out := req(t, "POST", u+"/convert/plan", []byte(`{"database": "shop", "schema": "public", "table": "m"}`), nil)
	if r.StatusCode != 200 || out["blocked"] != true || !strings.Contains(fmt.Sprint(out["findings"]), "pg-node3") {
		t.Errorf("plan without space: %d %v", r.StatusCode, out)
	}
	if j := send("start", 202); !strings.Contains(j.Error, "pg-node3") || steps() != "" {
		t.Errorf("started without space: %q", j.Error)
	}
	db.conv = convertDB{blocked: true}
	send("start", 422)
}

func TestWALHeld(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	q := agent.WALQueue{ArchiveMax: 20 << 30, SlotLimit: 50 << 30}
	full, disk := q, q
	full.Archive = 11 << 30
	disk.Disk = agent.FSUsage{SizeBytes: 100 << 30, AvailBytes: 5 << 30}
	gone := []agent.ReplicaState{{Name: "pg_node2", Slot: true, LagBytes: 30 << 30}}
	slow := []agent.ReplicaState{{Name: "pg-node2", Active: true, LagBytes: 2 << 30}}
	for _, x := range []struct {
		q    agent.WALQueue
		rs   []agent.ReplicaState
		weak bool
		want string
	}{
		{q: q}, {q: full, want: "11.0 GB of WAL"}, {q: disk, want: "only 5.0 GB are free"},
		{q: q, rs: gone, want: "pg_node2 is not connected"}, {q: q, rs: slow, want: "pg-node2 is 2.0 GB behind"},
		{q: q, rs: gone, weak: true}, {q: q, rs: slow, weak: true},
	} {
		for i := range c.Servers {
			c.Servers[i].WeakNetwork = x.weak && c.Servers[i].Name == "pg-node2"
		}
		if why, _ := walHeld(c, &x.q, x.rs); (why == "") != (x.want == "") || !strings.Contains(why, x.want) {
			t.Errorf("%+v: %q", x, why)
		}
	}
}
