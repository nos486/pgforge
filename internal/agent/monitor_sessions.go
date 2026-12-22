package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// maxSessionGroups bounds the series of one server: the busiest pairs of
// database and user are named, the rest is summed up as "(other)". Single
// sessions never get a series of their own; the panel lists those live.
const maxSessionGroups = 200

const otherSessions = "(other)"

const sessionsSQL = `SET statement_timeout = '8s'; SELECT json_build_object(
 'sessions', (SELECT coalesce(json_agg(json_build_object('db', d, 'user', u, 'state', s, 'n', n, 'oldest', oldest, 'sum', total)), '[]') FROM (
    SELECT coalesce(datname, '') d, coalesce(usename, '') u,
       CASE WHEN state LIKE 'idle in transaction%' THEN 'idle in transaction' WHEN state IN ('active', 'idle') THEN state ELSE 'other' END s,
       count(*) n, max(extract(epoch FROM clock_timestamp() - backend_start)) oldest, sum(extract(epoch FROM clock_timestamp() - backend_start)) total
    FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() GROUP BY 1, 2, 3) x),
 'databases', (SELECT coalesce(json_agg(json_build_object('db', datname, 'sessions', sessions, 'time', session_time / 1000, 'active', active_time / 1000,
    'abandoned', sessions_abandoned, 'fatal', sessions_fatal, 'killed', sessions_killed)), '[]') FROM pg_stat_database WHERE datname IS NOT NULL AND datname NOT LIKE 'template%'))`

// sessionGroup is the sessions of one user in one database in one state.
type sessionGroup struct {
	DB     string  `json:"db"`
	User   string  `json:"user"`
	State  string  `json:"state"`
	N      float64 `json:"n"`
	Oldest float64 `json:"oldest"` // seconds
	Sum    float64 `json:"sum"`    // seconds, all sessions together
}

func (g *sessionGroup) add(o sessionGroup) {
	g.N, g.Sum, g.Oldest = g.N+o.N, g.Sum+o.Sum, max(g.Oldest, o.Oldest)
}

// limitSessions merges the smallest pairs beyond the limit.
func limitSessions(in []sessionGroup, limit int) []sessionGroup {
	pair := func(g sessionGroup) [2]string { return [2]string{g.DB, g.User} }
	total := map[[2]string]float64{}
	for _, g := range in {
		total[pair(g)] += g.N
	}
	if len(total) <= limit {
		return in
	}
	pairs := make([][2]string, 0, len(total))
	for k := range total {
		pairs = append(pairs, k)
	}
	slices.SortFunc(pairs, func(a, b [2]string) int {
		return cmp.Or(cmp.Compare(total[b], total[a]), cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	})
	keep := map[[2]string]bool{}
	for _, k := range pairs[:limit] {
		keep[k] = true
	}
	var out []sessionGroup
	rest := map[string]*sessionGroup{}
	for _, g := range in {
		if keep[pair(g)] {
			out = append(out, g)
			continue
		}
		if rest[g.State] == nil {
			rest[g.State] = &sessionGroup{DB: otherSessions, User: otherSessions, State: g.State}
		}
		rest[g.State].add(g)
	}
	for _, g := range rest {
		out = append(out, *g)
	}
	return out
}

// byUser adds up the states.
func byUser(in []sessionGroup) []sessionGroup {
	var out []sessionGroup
	at := map[[2]string]int{}
	for _, g := range in {
		k := [2]string{g.DB, g.User}
		i, ok := at[k]
		if !ok {
			i = len(out)
			at[k] = i
			out = append(out, sessionGroup{DB: g.DB, User: g.User})
		}
		out[i].add(g)
	}
	return out
}

// sessions reports who is connected to PostgreSQL: how many sessions each
// user has in each database, how old they are and how long they last.
func (m *Monitor) sessions(ctx context.Context, p *promText) {
	out, err := m.O.psql(ctx, "postgres", sessionsSQL)
	if err != nil {
		return // pgforge_pg_answers tells
	}
	var s struct {
		Sessions  []sessionGroup `json:"sessions"`
		Databases []struct {
			DB        string  `json:"db"`
			Sessions  float64 `json:"sessions"`
			Time      float64 `json:"time"`
			Active    float64 `json:"active"`
			Abandoned float64 `json:"abandoned"`
			Fatal     float64 `json:"fatal"`
			Killed    float64 `json:"killed"`
		} `json:"databases"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &s); err != nil {
		m.Log.Warn("monitor: sessions", "err", err)
		return
	}
	users := map[string]map[string]bool{}
	for _, g := range s.Sessions {
		if users[g.DB] == nil {
			users[g.DB] = map[string]bool{}
		}
		users[g.DB][g.User] = true
	}
	groups := limitSessions(s.Sessions, maxSessionGroups)
	for _, g := range groups {
		p.gauge("pgforge_pg_sessions", "Client sessions on PostgreSQL.", g.N, "datname", g.DB, "usename", g.User, "state", g.State)
	}
	for _, g := range byUser(groups) {
		l := []string{"datname", g.DB, "usename", g.User}
		p.gauge("pgforge_pg_session_age_max_seconds", "Age of the oldest session.", g.Oldest, l...)
		p.gauge("pgforge_pg_session_age_avg_seconds", "Average age of the sessions.", g.Sum/g.N, l...)
	}
	for _, d := range s.Databases {
		l := []string{"datname", d.DB}
		p.gauge("pgforge_pg_connected_users", "Different users with a session in the database.", float64(len(users[d.DB])), l...)
		p.counter("pgforge_pg_database_sessions_total", "Sessions opened in the database.", d.Sessions, l...)
		p.counter("pgforge_pg_database_session_seconds_total", "Time spent by sessions in the database.", d.Time, l...)
		p.counter("pgforge_pg_database_active_seconds_total", "Time spent running statements in the database.", d.Active, l...)
		for reason, v := range map[string]float64{"abandoned": d.Abandoned, "fatal": d.Fatal, "killed": d.Killed} {
			p.counter("pgforge_pg_database_sessions_lost_total", "Sessions that did not end by the client's wish.", v, "datname", d.DB, "reason", reason)
		}
	}
}

// clients reports the applications' connections to PgBouncer. PostgreSQL sees
// only the pool, so this is where the real users are counted.
func (m *Monitor) clients(ctx context.Context, p *promText) {
	rows, err := m.O.pgbouncerShow(ctx, m.Root, "SHOW CLIENTS")
	if err != nil {
		m.Log.Warn("monitor: pgbouncer clients", "err", err)
		return
	}
	for _, g := range clientGroups(rows, time.Now()) {
		l := []string{"datname", g.DB, "usename", g.User}
		p.gauge("pgforge_client_sessions", "Client connections to PgBouncer.", g.N, l...)
		p.gauge("pgforge_client_session_age_max_seconds", "Age of the oldest client connection.", g.Oldest, l...)
		p.gauge("pgforge_client_session_age_avg_seconds", "Average age of the client connections.", g.Sum/g.N, l...)
	}
}

func clientGroups(rows []map[string]string, now time.Time) []sessionGroup {
	var in []sessionGroup
	for _, r := range rows {
		if r["database"] == "pgbouncer" {
			continue // its admin console, used by the exporter
		}
		g := sessionGroup{DB: r["database"], User: r["user"], N: 1}
		// "2026-12-22 13:00:00 UTC"
		if t, err := time.Parse("2006-01-02 15:04:05 MST", r["connect_time"]); err == nil {
			g.Sum = max(now.Sub(t).Seconds(), 0)
			g.Oldest = g.Sum
		}
		in = append(in, g)
	}
	return byUser(limitSessions(in, maxSessionGroups))
}
