package controller

import (
	"encoding/json"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

func TestBackupSpace(t *testing.T) {
	const tb = 1 << 40
	b := spec.Backup{RetentionFull: 2, RetentionDiff: 7, FullSchedule: "0 1 * * 0", DiffSchedule: "0 1 * * 1-6", RestoreTestSchedule: "0 4 * * 3"}
	// 4 TB without any backup yet: 3 fulls of 2 TB, 8 diffs of 5%, 21 days of WAL.
	s := estimateSpace(b, 4*tb, repoUse{})
	if got := float64(s.NeedBytes) / tb; got < 12 || got > 13 || len(s.Parts) != 4 {
		t.Fatalf("%.1f TB %+v", got, s.Parts)
	}
	for _, p := range s.Parts[:3] {
		if p.Measured {
			t.Fatalf("nothing was measured: %+v", p)
		}
	}
	if p := s.Parts[3]; p.What != "Restore test" || p.Bytes != 22<<30 {
		t.Fatalf("a sample is enough for 4 TB: %+v", p)
	}
	b.RestoreTestMode = spec.RestoreTestFull
	if f := estimateSpace(b, 4*tb, repoUse{}); f.NeedBytes-s.NeedBytes < 5*tb {
		t.Fatalf("a full test needs another copy: %d", f.NeedBytes)
	}
	if e := estimateSpace(b, 0, repoUse{}); e.NeedBytes != 0 || e.Parts != nil {
		t.Fatalf("%+v", e)
	}

	raw := json.RawMessage(`[{"backup":[
{"type":"full","database":{"repo-key":1},"info":{"size":1000000000000,"repository":{"delta":300000000000}}},
{"type":"full","database":{"repo-key":2},"info":{"size":1,"repository":{"delta":1}}},
{"type":"diff","database":{"repo-key":1},"info":{"size":1000000000000,"repository":{"delta":10000000000}}},
{"type":"diff","database":{"repo-key":1},"info":{"size":1000000000000,"repository":{"delta":30000000000}}}]}]`)
	u, err := readRepoUse(raw, &agent.ArchiveGap{BytesPerDay: 5e9})
	if err != nil || u.data != 1e12 || u.full != 0.3 || u.diff != 0.02 || u.incr != 0 || u.walPerDay != 5e9 {
		t.Fatalf("%v %+v", err, u)
	}
	m := estimateSpace(b, 2e12, u) // planning for twice the size
	if p := m.Parts[0]; !p.Measured || p.Bytes != 18e11 {
		t.Fatalf("%+v", p)
	}
	if p := m.Parts[2]; !p.Measured || p.Bytes != 21e10 {
		t.Fatalf("%+v", p)
	}
	// A backup of an almost empty cluster says nothing about its future load.
	u, _ = readRepoUse(json.RawMessage(`[{"backup":[{"type":"full","info":{"size":30000000,"repository":{"delta":4000000}}}]}]`), nil)
	if u.data != 30000000 || u.full != 0 {
		t.Fatalf("%+v", u)
	}
	for expr, want := range map[string]float64{"0 1 * * 0": 1, "0 1 * * 1-6": 6, "0 * * * *": 168, "off": 0} {
		if got := perWeek(expr); got < want-0.5 || got > want+0.5 {
			t.Errorf("%s: %v", expr, got)
		}
	}
}
