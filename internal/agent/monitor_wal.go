package agent

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
)

// walCounter turns the WAL of each database in pg_stat_statements into a
// counter that never goes back. The view forgets its least used statements,
// so a sum over it can drop; a drop adds nothing, and the forgotten bytes
// end up in the part of the WAL that no database is named for.
type walCounter struct {
	last, total map[string]float64
}

func (c *walCounter) update(now map[string]float64) map[string]float64 {
	if c.total == nil {
		c.total = map[string]float64{}
	}
	for db := range c.total {
		if _, ok := now[db]; !ok {
			delete(c.total, db) // dropped or renamed
		}
	}
	for db, v := range now {
		if old, ok := c.last[db]; ok {
			c.total[db] += max(v-old, 0)
		} else {
			c.total[db] += 0 // counted from here on
		}
	}
	c.last = now
	return c.total
}

func databaseWALSQL(schema string) string {
	return `SET statement_timeout = '8s'; SELECT CASE WHEN pg_is_in_recovery() THEN 'null' ELSE (SELECT coalesce(json_object_agg(d.datname, coalesce(x.w, 0)), '{}') FROM pg_database d
 LEFT JOIN (SELECT dbid, sum(wal_bytes) w FROM ` + quoteIdent(schema) + `.pg_stat_statements(false) WHERE toplevel GROUP BY dbid) x ON x.dbid = d.oid
 WHERE d.datallowconn AND NOT d.datistemplate) END`
}

// databaseWAL reports how much WAL the statements of each database wrote, on
// the primary only. It is what tells the write load of the databases apart.
func (m *Monitor) databaseWAL(ctx context.Context, p *promText) {
	loc, err := m.O.findExtension(ctx, "pg_stat_statements")
	if err != nil || loc == nil {
		return
	}
	out, err := m.O.psql(ctx, loc.Database, databaseWALSQL(loc.Schema))
	var now map[string]float64
	if err == nil {
		err = json.Unmarshal([]byte(strings.TrimSpace(out)), &now)
	}
	if err != nil {
		if m.Log != nil {
			m.Log.Warn("monitor: wal per database", "err", err)
		}
		return
	}
	if now == nil { // a replica: start again after a promotion
		m.wal.last = nil
		return
	}
	total := m.wal.update(now)
	names := make([]string, 0, len(total))
	for db := range total {
		names = append(names, db)
	}
	slices.Sort(names)
	for _, db := range names {
		p.counter("pgforge_pg_database_wal_bytes_total", "WAL written by the statements of the database since the agent started (pg_stat_statements).", total[db], "datname", db)
	}
}
