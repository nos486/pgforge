package agent

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSlotWatch(t *testing.T) {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, "app/postgres"), 0o755)
	x := &sqlExec{rules: []sqlRule{{match: "pg_stat_replication"}}}
	w := &SlotWatch{X: x, Root: root}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	check := func(after time.Duration, out string) ReplicaWALReport {
		t.Helper()
		now = now.Add(after)
		x.rules[0].out = out
		if err := w.Check(context.Background(), now); err != nil {
			t.Fatal(err)
		}
		return *w.Report()
	}
	// 1000 MiB limit, 16 MiB segments; the replica streams at 160 MiB.
	const mb = 1 << 20
	r := check(0, `{"in_recovery":false,"lsn":167772160,"oldest":"0000000000000005","segment":16777216,"limit":1048576000,"slots":[{"name":"n3","restart":167772160,"flushed":167772160}]}`)
	if x := r.Replicas[0]; !x.Streaming || !x.Streamable || x.BehindBytes != 0 {
		t.Fatalf("%+v", x)
	}
	// Cut for 10 minutes, 600 MiB written: 1 MiB/s, 400 MiB left.
	r = check(10*time.Minute, `{"in_recovery":false,"lsn":796917760,"oldest":"0000000000000009","segment":16777216,"limit":1048576000,"slots":[{"name":"n3","restart":167772160,"flushed":null}]}`)
	c := r.Replicas[0]
	if c.Streaming || !c.Streamable || c.BehindBytes != 600*mb || *c.BytesLeft != 400*mb || *c.SecondsLeft != 400 {
		t.Fatalf("%+v rate %v", c, r.RateBytes)
	}
	// Past the limit Patroni recreates the slot at the current position. The
	// slot looks healthy, but the WAL from 160 MiB on is gone.
	w = &SlotWatch{X: x, Root: root} // an agent restart keeps the position
	r = check(10*time.Minute, `{"in_recovery":false,"lsn":1426063360,"oldest":"0000000000000046","segment":16777216,"limit":1048576000,"slots":[{"name":"n3","restart":1426063360,"flushed":null}]}`)
	if c = r.Replicas[0]; c.Streamable || c.BehindBytes != 1200*mb || c.BytesLeft != nil {
		t.Fatalf("%+v", c)
	}
	var m bytes.Buffer
	w.WriteMetrics(&m, now)
	if !strings.Contains(m.String(), `pgforge_replica_streamable{slot="n3"} 0`) {
		t.Fatal(m.String())
	}
	rep := &WALReport{}
	rep.AddReplicas(w.Report())
	if len(rep.Findings) != 1 || rep.Findings[0].Level != "critical" {
		t.Fatalf("%+v", rep.Findings)
	}
	// It caught up from an archive and streams again.
	r = check(time.Minute, `{"in_recovery":false,"lsn":1426063360,"oldest":"0000000000000046","segment":16777216,"limit":1048576000,"slots":[{"name":"n3","restart":1426063360,"flushed":1426063360}]}`)
	if c = r.Replicas[0]; !c.Streamable || !c.Streaming {
		t.Fatalf("%+v", c)
	}
	// A standby reports nothing and forgets the positions.
	r = check(time.Minute, `{"in_recovery":true,"lsn":0,"oldest":"0000000000000046","segment":16777216,"limit":1048576000,"slots":[{"name":"n3","restart":1,"flushed":null}]}`)
	if r.Primary || len(r.Replicas) != 0 || len(w.st.Marks) != 0 {
		t.Fatalf("%+v", r)
	}
	x.rules[0].err = errors.New("connection refused")
	if w.Check(context.Background(), now) == nil {
		t.Fatal("psql error hidden")
	}
}

func TestSegmentStart(t *testing.T) {
	if p, ok := segmentStart("00000002000000FF", 16<<20); !ok || p != 2<<32+0xFF*16<<20 {
		t.Fatalf("%d %v", p, ok)
	}
	if _, ok := segmentStart("", 16<<20); ok {
		t.Fatal("empty name accepted")
	}
}

func TestWALHeadroom(t *testing.T) {
	r := &WALReport{WALBytes: 5 << 30, Disk: &FSUsage{SizeBytes: 100 << 30, AvailBytes: 40 << 30}, Slots: []WALSlot{{Name: "a", Active: true}},
		Settings: WALSettings{MaxWALSize: 4 << 30, MaxSlotWALKeepSize: 50 << 30}}
	if f, ok := r.Headroom(); !ok || f != -9<<30 {
		t.Fatalf("%d %v", f, ok)
	}
	if f := DiagnoseWAL(r); len(f) != 1 || f[0].Cause != "the WAL limit does not fit on the disk" {
		t.Fatalf("%+v", f)
	}
}
