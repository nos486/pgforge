package migrate

import (
	"testing"

	"github.com/nos486/pgforge/internal/agent"
)

func codes(fs []Finding) map[string]string {
	m := map[string]string{}
	for _, f := range fs {
		m[f.Code] = f.Severity
	}
	return m
}

func TestCheck(t *testing.T) {
	dst := &agent.MigrationTarget{Version: "18.7", VersionNum: 180007, FreeMB: 1 << 20, Databases: []string{"postgres"},
		Available: []agent.MigrationExtension{{Name: "timescaledb", Version: "2.30.3"}}}
	src := &agent.MigrationFacts{Version: "16.6", VersionNum: 160006, Timescale: "2.17.2", Encoding: "UTF8", WALLevel: "replica",
		TrackCounts: true, SSL: true, DBBytes: 100 << 30,
		Extensions:  []agent.MigrationExtension{{Name: "plpgsql", Version: "1.0"}, {Name: "timescaledb", Version: "2.17.2"}},
		Hypertables: []agent.MigrationHypertable{{Schema: "public", Name: "m", Readable: true}},
		Tables:      []agent.MigrationTable{{Schema: "public", Name: "small", Readable: true, Changes: 5, CopyBytes: 1 << 20}}}
	if fs := Check(src, dst, "app"); len(fs) != 0 {
		t.Fatalf("a clean source has findings: %+v", fs)
	}

	old, ger := *src, *dst
	old.VersionNum, old.Version, old.Collate = 140010, "14.10", "de_DE.UTF-8"
	ger.Locales = []string{"C", "en_US.utf8"}
	if got := codes(Check(&old, &ger, "app")); got["pg.old"] != Warning || got["locale"] != Warning {
		t.Errorf("an old source with another locale: %v", got)
	}
	old.VersionNum = 110000
	ger.Locales = append(ger.Locales, "de_DE.utf8")
	if got := codes(Check(&old, &ger, "app")); got["pg.old"] != Blocker || got["locale"] != "" {
		t.Errorf("a too old source: %v", got)
	}

	bad := *src
	bad.VersionNum, bad.Version, bad.InRecovery, bad.TrackCounts, bad.SSL = 190000, "19.0", true, false, false
	bad.Extensions = append(bad.Extensions, agent.MigrationExtension{Name: "madlib", Version: "2.1"})
	bad.Hypertables = []agent.MigrationHypertable{{Schema: "public", Name: "m", Retention: true, Caggs: 1}}
	bad.Tables = []agent.MigrationTable{{Schema: "public", Name: "big", Readable: true, Changes: 1, CopyBytes: 50 << 30}}
	bad.DBBytes, bad.LargeObjects = 4<<40, 3
	fs := Check(&bad, dst, "postgres")
	got := codes(fs)
	for code, sev := range map[string]string{"pg.newer": Blocker, "source.standby": Blocker, "source.track_counts": Blocker, "extension.missing": Blocker,
		"privilege": Blocker, "disk": Blocker, "table.big": Warning, "large_objects": Warning, "ssl": Warning, "cagg.history": Info} {
		if got[code] != sev {
			t.Errorf("%s: got %q, want %q", code, got[code], sev)
		}
	}
	if fs[0].Severity != Blocker || fs[len(fs)-1].Severity != Info {
		t.Errorf("findings are not sorted by severity: %+v", fs)
	}

	same := *src
	same.VersionNum, same.Timescale = 180003, "2.30.3"
	if got := codes(Check(&same, dst, "app")); got["physical.possible"] != Info {
		t.Errorf("matching versions: %v", got)
	}
}

func TestEstimates(t *testing.T) {
	src := &agent.MigrationFacts{
		Hypertables: []agent.MigrationHypertable{{CopyBytes: 900, IndexBytes: 40, NewestChunkBytes: 50}},
		Tables:      []agent.MigrationTable{{CopyBytes: 100, IndexBytes: 10}}}
	e := Estimates(src, &agent.MigrationTrial{BytesPerSecond: 10, Workers: 4})
	if e == nil || e.CopyBytes != 1000 || e.IndexBytes != 50 || e.CopySeconds != 100 || e.SwitchSeconds != 5 || e.Workers != 4 {
		t.Fatalf("%+v", e)
	}
	if Estimates(src, nil) != nil || Estimates(src, &agent.MigrationTrial{}) != nil {
		t.Fatal("no speed, no estimate")
	}
}

func TestPausesAndPublication(t *testing.T) {
	src := &agent.MigrationFacts{Hypertables: []agent.MigrationHypertable{{Schema: "public", Name: "m", NewestChunkBytes: 1 << 30}},
		Tables: []agent.MigrationTable{
			{Schema: "S x", Name: "orders", CopyBytes: 40 << 30, Changes: 5, ReplicaIdent: true},
			{Schema: "public", Name: "nokey", CopyBytes: 2 << 30, Changes: 5},
			{Schema: "public", Name: "static", CopyBytes: 90 << 30, ReplicaIdent: true},
			{Schema: "public", Name: "small", CopyBytes: 1 << 20, Changes: 5, ReplicaIdent: true}}}
	e := Estimates(src, &agent.MigrationTrial{BytesPerSecond: 100 << 20})
	if len(e.Tables) != 4 || e.Tables[0].Table != "S x.orders" || int(e.Tables[0].Seconds) != 409 || !e.Tables[0].Logical || e.Tables[1].Logical {
		t.Fatalf("%+v", e.Tables)
	}
	if q := PublicationSQL(src); q != "CREATE PUBLICATION pgforge_migration FOR TABLE\n  \"S x\".\"orders\";" {
		t.Fatal(q)
	}
}
