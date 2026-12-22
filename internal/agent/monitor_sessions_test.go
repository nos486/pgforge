package agent

import (
	"fmt"
	"testing"
	"time"
)

func TestLimitSessions(t *testing.T) {
	var in []sessionGroup
	for i := range 5 {
		in = append(in, sessionGroup{DB: "app", User: fmt.Sprint("u", i), State: "idle", N: float64(i + 1), Oldest: float64(i), Sum: 10})
	}
	in = append(in, sessionGroup{DB: "app", User: "u0", State: "active", N: 10, Oldest: 3, Sum: 1})
	if got := limitSessions(in, 5); len(got) != len(in) {
		t.Fatalf("nothing to merge: %v", got)
	}
	got := limitSessions(in, 2) // u0 (11) and u4 (5) stay
	total, other := 0.0, sessionGroup{}
	for _, g := range got {
		total += g.N
		switch g.User {
		case otherSessions:
			other = g
		case "u0", "u4":
		default:
			t.Errorf("%s is named", g.User)
		}
	}
	if total != 25 || other.N != 9 || other.Oldest != 3 || other.Sum != 30 || len(got) != 4 {
		t.Fatalf("total %v, other %+v, %v", total, other, got)
	}
}

func TestClientGroups(t *testing.T) {
	now := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
	row := func(db, user, at string) map[string]string {
		return map[string]string{"database": db, "user": user, "connect_time": at}
	}
	got := clientGroups([]map[string]string{
		row("app", "web", "2026-12-22 12:59:00 UTC"), row("app", "web", "2026-12-22 12:57:00 UTC"),
		row("app", "job", "2026-12-22 13:00:05 UTC"), row("pgbouncer", "pgforge_monitor", "2026-12-22 12:00:00 UTC"),
	}, now)
	if len(got) != 2 || got[0] != (sessionGroup{DB: "app", User: "web", N: 2, Oldest: 180, Sum: 240}) || got[1].N != 1 || got[1].Oldest != 0 {
		t.Fatalf("%+v", got)
	}
}
