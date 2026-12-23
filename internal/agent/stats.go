package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// PGStats are the live counters the advisor reads (plan §8b.6 auto-tune):
// temp files, checkpoints, autovacuum, connections, temp usage per role.
type PGStats struct {
	VersionNum          int        `json:"version_num"`
	StatsAgeSeconds     float64    `json:"stats_age_seconds"`
	TempFiles           int64      `json:"temp_files"`
	TempBytes           int64      `json:"temp_bytes"`
	CheckpointsTimed    int64      `json:"checkpoints_timed"`
	CheckpointsReq      int64      `json:"checkpoints_req"`
	AutovacuumBusy      int        `json:"autovacuum_busy"`
	AutovacuumMax       int        `json:"autovacuum_max"`
	Connections         int        `json:"connections"`
	MaxConnections      int        `json:"max_connections"`
	DeadTupleTables     int        `json:"dead_tuple_tables"`
	RoleTemp            []RoleTemp `json:"role_temp"`
	StatementsAvailable bool       `json:"statements_available"`
}

// RoleTemp is the temp-file traffic of one role (pg_stat_statements).
type RoleTemp struct {
	Role            string `json:"role"`
	TempBlksWritten int64  `json:"temp_blks_written"`
	Calls           int64  `json:"calls"`
}

const statsQuery = `SELECT json_build_object(
 'version_num', current_setting('server_version_num')::int,
 'stats_age_seconds', (SELECT extract(epoch FROM now() - coalesce(min(stats_reset), pg_postmaster_start_time())) FROM pg_stat_database),
 'temp_files', (SELECT coalesce(sum(temp_files), 0) FROM pg_stat_database),
 'temp_bytes', (SELECT coalesce(sum(temp_bytes), 0) FROM pg_stat_database),
 'autovacuum_busy', (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'autovacuum worker'),
 'autovacuum_max', current_setting('autovacuum_max_workers')::int,
 'connections', (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'),
 'max_connections', current_setting('max_connections')::int,
 'statements_available', EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements'))`

// Stats reads the advisor's counters on this node.
func (o *Ops) Stats(ctx context.Context) (*PGStats, error) {
	out, err := o.psql(ctx, "postgres", statsQuery)
	if err != nil {
		return nil, err
	}
	var st PGStats
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &st); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	cp := `SELECT checkpoints_timed || ',' || checkpoints_req FROM pg_stat_bgwriter`
	if st.VersionNum >= 170000 {
		cp = `SELECT num_timed || ',' || num_requested FROM pg_stat_checkpointer`
	}
	if out, err = o.psql(ctx, "postgres", cp); err != nil {
		return nil, err
	}
	a, b, _ := strings.Cut(strings.TrimSpace(out), ",")
	st.CheckpointsTimed, _ = strconv.ParseInt(a, 10, 64)
	st.CheckpointsReq, _ = strconv.ParseInt(b, 10, 64)

	out, err = o.psql(ctx, "postgres", `SELECT coalesce(json_agg(datname), '[]') FROM pg_database WHERE datallowconn AND NOT datistemplate`)
	if err != nil {
		return nil, err
	}
	var dbs []string
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &dbs); err != nil {
		return nil, err
	}
	for _, db := range dbs {
		out, err := o.psql(ctx, db, `SELECT count(*) FROM pg_stat_user_tables WHERE n_dead_tup > 10000 AND n_dead_tup > 0.2 * n_live_tup`)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", db, err)
		}
		n, _ := strconv.Atoi(strings.TrimSpace(out))
		st.DeadTupleTables += n
	}
	st.RoleTemp = []RoleTemp{}
	if loc, _ := o.findExtension(ctx, "pg_stat_statements"); st.StatementsAvailable && loc != nil {
		out, err := o.psql(ctx, loc.Database, `SELECT coalesce(json_agg(json_build_object('role', role, 'temp_blks_written', t, 'calls', c) ORDER BY t DESC), '[]')
FROM (SELECT r.rolname AS role, sum(s.temp_blks_written)::bigint AS t, sum(s.calls)::bigint AS c
      FROM `+quoteIdent(loc.Schema)+`.pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid
      GROUP BY r.rolname HAVING sum(s.temp_blks_written) > 0 ORDER BY 2 DESC LIMIT 10) x`)
		if err == nil {
			_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &st.RoleTemp)
		}
	}
	return &st, nil
}
