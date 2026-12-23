package render

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

// series maps `name{labels}` to its value; m is minutes before the moment the
// rules are evaluated (negative or zero).
type series map[string]func(now, m float64) float64

func flat(v float64) func(now, m float64) float64 { return func(_, _ float64) float64 { return v } }

// perMin is a counter that grows by v every minute.
func perMin(v float64) func(now, m float64) float64 {
	return func(_, m float64) float64 { return v * (m + 10000) }
}

// ago is a timestamp v seconds in the past, at every moment.
func ago(v float64) func(now, m float64) float64 {
	return func(now, m float64) float64 { return now + m*60 - v }
}

// step is a until five minutes before the evaluation, then b.
func step(a, b float64) func(now, m float64) float64 {
	return func(_, m float64) float64 {
		if m < -5 {
			return a
		}
		return b
	}
}

// healthySeries is every metric the rules read, on a cluster without a problem.
func healthySeries() series {
	const gb = 1 << 30
	s := series{}
	add := func(name, labels string, f func(now, m float64) float64) {
		if labels != "" {
			labels = "," + labels
		}
		s[name+`{cluster="main"`+labels+`}`] = f
	}
	add("pgforge_convert_running", `node="pg-node1",datname="app",table="public.t"`, func(_, m float64) float64 { return b2f(int(-m)%3 == 0) }) // steps with pauses
	for _, n := range []string{"pg-node1", "pg-node2", "pg-node3", "lb-a", "lb-b", "controller", "repo"} {
		l := `node="` + n + `"`
		add("up", l+`,job="node"`, flat(1))
		add("up", l+`,job="agent"`, flat(1))
		add("node_filesystem_avail_bytes", l+`,fstype="xfs",mountpoint="/app"`, flat(60*gb))
		add("node_filesystem_size_bytes", l+`,fstype="xfs",mountpoint="/app"`, flat(100*gb))
		add("node_filesystem_files_free", l+`,fstype="xfs",mountpoint="/app"`, flat(9e6))
		add("node_filesystem_files", l+`,fstype="xfs",mountpoint="/app"`, flat(1e7))
		add("node_filesystem_files_free", l+`,fstype="vfat",mountpoint="/boot/efi"`, flat(0)) // has no inodes
		add("node_filesystem_files", l+`,fstype="vfat",mountpoint="/boot/efi"`, flat(0))
		add("node_vmstat_oom_kill", l, flat(3))
		add("node_timex_offset_seconds", l, flat(0.001))
		add("node_timex_sync_status", l, flat(1))
		add("node_cpu_seconds_total", l+`,mode="idle",cpu="0"`, perMin(48))
		add("node_memory_MemAvailable_bytes", l, flat(30*gb))
		add("node_memory_MemTotal_bytes", l, flat(64*gb))
		add("node_memory_SwapTotal_bytes", l, flat(4*gb))
		add("node_memory_SwapFree_bytes", l, flat(4*gb))
		add("node_vmstat_pswpin", l, flat(100))
		add("node_pressure_memory_waiting_seconds_total", l, perMin(0.1))
		add("node_disk_read_time_seconds_total", l+`,device="sda"`, perMin(1))
		add("node_disk_write_time_seconds_total", l+`,device="sda"`, perMin(1))
		add("node_disk_reads_completed_total", l+`,device="sda"`, perMin(3000))
		add("node_disk_writes_completed_total", l+`,device="sda"`, perMin(3000))
		add("node_network_receive_errs_total", l+`,device="eth0"`, flat(5))
		add("node_network_transmit_errs_total", l+`,device="eth0"`, flat(0))
		add("pgforge_cert_expiry_timestamp_seconds", l+`,path="/app/x.crt"`, ago(-300*86400))
		add("pgforge_docker_up", l, flat(1))
		add("pgforge_container_running", l+`,container="exporters",project="exporters"`, flat(1))
		add("pgforge_container_restarts_total", l+`,container="exporters",project="exporters"`, flat(7))
		add("pgforge_container_healthy", l+`,container="exporters",project="exporters"`, flat(1))
		add("pgforge_firewall_loaded", l+`,backend="nftables"`, flat(1))
		add("pgforge_log_dir_bytes", l+`,service="postgres"`, flat(gb))
		add("pgforge_monitor_collected_timestamp_seconds", l+`,part="fast"`, ago(10))
	}
	for i, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
		l := `node="` + n + `"`
		primary := b2f(i == 0)
		for _, j := range []string{"patroni", "postgres", "etcd", "pgbouncer"} {
			add("up", l+`,job="`+j+`"`, flat(1))
		}
		add("patroni_primary", l, flat(primary))
		add("patroni_postgres_running", l, flat(1))
		add("patroni_dcs_last_seen", l, ago(5))
		add("patroni_postgres_timeline", l, flat(4))
		add("patroni_is_paused", l, flat(0))
		add("patroni_pending_restart", l, flat(0))
		add("patroni_sync_standby", l, flat(b2f(i == 1)))
		add("patroni_failsafe_mode_is_active", l, flat(0))
		add("pg_up", l, flat(1))
		add("pg_replication_lag_seconds", l, flat(0))
		add("pg_stat_archiver_failed_count", l, flat(2))
		add("pg_stat_activity_count", l+`,state="active"`, flat(20))
		add("pg_settings_max_connections", l, flat(200))
		add("pg_database_wraparound_age_datfrozenxid_seconds", l+`,datname="app"`, flat(1e8))
		add("pg_stat_database_conflicts", l+`,datname="app"`, flat(12))
		add("pg_stat_database_deadlocks", l+`,datname="app"`, flat(12))
		add("pg_stat_database_temp_bytes", l+`,datname="app"`, perMin(1e6))
		add("pg_stat_checkpointer_num_requested_total", l, perMin(0.01))
		add("pg_stat_checkpointer_num_timed_total", l, perMin(0.2))
		add("pgbouncer_used_clients", l, flat(float64(400+i)))
		add("pgbouncer_config_max_client_connections", l, flat(float64(1000*(i+1)))) // differs per server
		add("pgbouncer_pools_client_maxwait_seconds", l+`,database="app"`, flat(0))
		add("pgbouncer_pools_client_waiting_connections", l+`,database="app"`, flat(0))
		pg := func(name string, v float64) { add("pgforge_pg_"+name, l, flat(v)) }
		pg("in_recovery", 1-primary)
		pg("start_time_seconds", 1.7e9)
		pg("longest_transaction_seconds", 3)
		pg("idle_in_transaction_seconds", 0)
		pg("blocked_sessions", 0)
		pg("sync_waiters", 0)
		pg("oldest_xmin_seconds", 3)
		pg("background_workers", 4)
		pg("background_workers_max", 16)
		pg("wal_dir_bytes", 4*gb)
		pg("wal_fs_size_bytes", 100*gb)
		pg("archive_oldest_ready_seconds", 0)
		pg("checksum_failures_total", 0)
		pg("config_file_errors", 0)
		add("pgforge_pg_wal_position_bytes", l, perMin(60<<20))
		add("pgforge_pg_table_dead_rows", l+`,datname="app",table="public.t"`, flat(5e4))
		add("pgforge_pg_table_live_rows", l+`,datname="app",table="public.t"`, flat(1e6))
		add("etcd_server_has_leader", l, flat(1))
		add("etcd_mvcc_db_total_size_in_bytes", l, flat(1e7))
		add("etcd_server_quota_backend_bytes", l, flat(2e9))
		add("etcd_server_leader_changes_seen_total", l, flat(9))
		add("pgforge_etcd_alarm", l+`,alarm="NOSPACE"`, flat(0))
		for le, v := range map[string]float64{"0.004": 100, "0.032": 100, "0.256": 100, "+Inf": 100} {
			add("etcd_disk_wal_fsync_duration_seconds_bucket", l+`,le="`+le+`"`, perMin(v))
		}
		add("pgforge_diskguard_engaged", l, flat(0))
		add("pgforge_diskguard_check_errors", l, flat(0))
		add("pgforge_diskguard_checked_timestamp_seconds", l, ago(30))
		if i > 0 {
			add("pgforge_pg_replica_lag_bytes", `node="pg-node1",replica="`+n+`"`, flat(1000))
			// Replicas keep a copy of the slots; nobody uses it.
			add("pgforge_pg_replication_slot_active", l+`,slot="pg_node1"`, flat(0))
			add("pgforge_pg_replication_slot_active", `node="pg-node1",slot="`+strings.ReplaceAll(n, "-", "_")+`"`, flat(1))
			add("pgforge_pg_replication_slot_lost", `node="pg-node1",slot="`+strings.ReplaceAll(n, "-", "_")+`"`, flat(0))
			add("pgforge_pg_replication_slot_retained_bytes", `node="pg-node1",slot="`+strings.ReplaceAll(n, "-", "_")+`"`, flat(1000))
			add("pgforge_replica_streamable", `node="pg-node1",slot="`+strings.ReplaceAll(n, "-", "_")+`"`, flat(1))
			add("pgforge_replica_wal_left_bytes", `node="pg-node1",slot="`+strings.ReplaceAll(n, "-", "_")+`"`, flat(49*gb))
		}
	}
	add("pgforge_pg_replica_lag_bytes", `node="pg-node1",replica="dr-node1"`, flat(5*gb)) // a DR site may be far behind
	for _, j := range []string{"1000", "1001"} {
		l := `node="pg-node1",datname="app",job_id="` + j + `",proc="policy_refresh_continuous_aggregate"`
		add("pgforge_tsdb_job_failed", l, flat(0))
		add("pgforge_tsdb_job_paused", l, flat(0))
		add("pgforge_tsdb_job_late_seconds", l, flat(2))
		add("pgforge_tsdb_job_interval_seconds", l, flat(3600))
		add("pgforge_tsdb_job_since_success_seconds", l, flat(1800))
	}
	add("pgforge_tsdb_uncompressed_chunks", `node="pg-node1",datname="app",hypertable="public.h"`, flat(1))
	for i, n := range []string{"lb-a", "lb-b"} {
		l := `node="` + n + `"`
		add("up", l+`,job="haproxy"`, flat(1))
		add("haproxy_backend_active_servers", l+`,proxy="pg_rw"`, flat(1))
		add("haproxy_backend_active_servers", l+`,proxy="pg_ro_replicas"`, flat(2))
		add("haproxy_frontend_current_sessions", l+`,proxy="pg_rw"`, flat(100))
		add("haproxy_frontend_limit_sessions", l+`,proxy="pg_rw"`, flat(2000))
		add("pgforge_vip_held", l+`,vip="10.10.0.100"`, flat(b2f(i == 0)))
	}
	for _, k := range []string{"full", "diff", "incr", "restore-test"} {
		add("pgforge_backup_last_success_timestamp_seconds", `node="repo",repo="1",kind="`+k+`"`, ago(3600))
		add("pgforge_backup_last_run_ok", `node="repo",repo="1",kind="`+k+`"`, flat(1))
	}
	add("pgforge_backup_running", `node="repo"`, flat(0))
	add("pg_stat_archiver_archived_count", `node="pg-node1"`, func(_, m float64) float64 { return m + 10000 })
	add("pgforge_archive_missing_segments", `node="repo",repo="1"`, flat(0))
	add("pgforge_archive_newest_timestamp_seconds", `node="repo",repo="1"`, ago(60))
	add("pgforge_repo_fs_avail_bytes", `node="repo",repo="1"`, flat(500*gb))
	add("pgforge_repo_fs_size_bytes", `node="repo",repo="1"`, flat(1000*gb))
	add("pgforge_logical_backup_last_run_ok", `node="repo",schedule="nightly"`, flat(1))
	add("pgforge_alert_watch_receiver_ok", `node="lb-a",channel="webhook"`, flat(1))
	add("pgforge_alert_watch_receiver_ok", `node="lb-a",channel="mail"`, flat(0)) // the other way is enough
	add("pgforge_minio_up", `node="repo"`, flat(1))
	add("pgforge_chaos_fault_active", `node="pg-node1"`, flat(0))
	add("pgforge_chaos_undo_failed", `node="pg-node1"`, flat(0))
	add("pgforge_config_drift_items", `kind="dcs"`, flat(0))
	add("pgforge_config_drift_check_errors", "", flat(0))
	add("pgforge_config_drift_checked_timestamp_seconds", "", ago(60))
	add("pgforge_config_last_apply_ok", "", flat(1))
	add("pgforge_config_left_behind_since_timestamp_seconds", "", flat(0))
	for _, k := range []string{"rw", "ro"} {
		add("pgforge_probe_up", `service="`+k+`"`, flat(1))
		add("pgforge_probe_duration_seconds", `service="`+k+`"`, flat(0.02))
	}
	add("pgforge_job_running", "", flat(0))

	for _, j := range []string{"pgforge-controller", "victoriametrics", "vmalert", "alertmanager", "loki"} {
		s[`up{job="`+j+`"}`] = flat(1)
	}
	s[`pgforge_registry_disk_used_ratio{cluster="main"}`] = flat(0.3)
	s[`pgforge_controller_standby_last_sync_timestamp_seconds{standby="ctl2"}`] = ago(60)
	s[`pgforge_controller_standby_registry_errors{standby="ctl2"}`] = flat(0)
	s[`pgforge_controller_backup_timestamp_seconds{job="pgforge-controller"}`] = ago(3600)
	s[`pgforge_controller_backup_ok{job="pgforge-controller"}`] = flat(1)
	s[`pgforge_controller_role{role="active"}`] = flat(1)
	s[`alertmanager_notifications_failed_total{integration="webhook",job="alertmanager"}`] = flat(4)
	s[`vmalert_alerting_rules_errors_total{job="vmalert",alertname="x"}`] = flat(4)
	s[`pgforge_audit_export_failures{sink="syslog"}`] = flat(0)
	return s
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// TestRulesIT evaluates every alert rule on a real VictoriaMetrics: none may
// match on a healthy cluster, and each must match on its own problem.
// Opt-in: PGFORGE_IT_DOCKER=1 (needs Docker).
func TestRulesIT(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 to run against Docker")
	}
	image := os.Getenv("PGFORGE_IT_VM_IMAGE")
	if image == "" {
		image = "victoriametrics/victoria-metrics:v1.159.0"
	}
	exprs := ruleExprs(t, example(t))
	weak := example(t) // pg-node3 stands behind a weak network
	for i := range weak.Servers {
		weak.Servers[i].WeakNetwork = weak.Servers[i].Name == "pg-node3"
	}
	weakExprs := ruleExprs(t, weak)

	const gb = 1 << 30
	set := func(f func(now, m float64) float64, keys ...string) series {
		s := series{}
		for _, k := range keys {
			s[k] = f
		}
		return s
	}
	// n is a metric of one server; gone removes a series.
	n := func(name, node, more string) string {
		if more != "" {
			more = "," + more
		}
		return name + `{cluster="main",node="` + node + `"` + more + `}`
	}
	p := func(name string) string { return n("pgforge_pg_"+name, "pg-node1", "") }
	ts := `datname="app",job_id="1000",proc="policy_refresh_continuous_aggregate"`
	fs := `fstype="xfs",mountpoint="/app"`
	ct := `container="exporters",project="exporters"`
	replica := func(r string) string { return n("pgforge_pg_replica_lag_bytes", "pg-node1", `replica="`+r+`"`) }
	fsync := func(fast, mid, slow float64) series {
		s := series{}
		for le, v := range map[string]float64{"0.004": fast, "0.032": mid, "0.256": slow, "+Inf": 100} {
			s[n("etcd_disk_wal_fsync_duration_seconds_bucket", "pg-node1", `le="`+le+`"`)] = perMin(v)
		}
		return s
	}
	flap := func(_, m float64) float64 { return b2f(int(-m)%2 == 0) }
	growing := func(per float64) func(now, m float64) float64 {
		return func(_, m float64) float64 { return float64(int(m+1000) / int(per)) }
	}

	cases := map[string]series{
		"PatroniNoLeader":            set(flat(0), n("patroni_primary", "pg-node1", "")),
		"PatroniTwoPrimaries":        set(flat(0), n("pgforge_pg_in_recovery", "pg-node2", "")),
		"PatroniMemberDown":          set(flat(0), n("up", "pg-node2", `job="patroni"`)),
		"PatroniMembersDown":         set(flat(0), n("up", "pg-node2", `job="patroni"`), n("patroni_postgres_running", "pg-node3", "")),
		"PatroniDcsUnreachable":      set(ago(60), n("patroni_dcs_last_seen", "pg-node1", "")),
		"PatroniFailoverOccurred":    set(step(4, 5), n("patroni_postgres_timeline", "pg-node1", "")),
		"PatroniPausedTooLong":       set(flat(1), n("patroni_is_paused", "pg-node1", "")),
		"PatroniPendingRestart":      set(flat(1), n("patroni_pending_restart", "pg-node1", "")),
		"PgSyncDegraded":             set(flat(0), n("patroni_sync_standby", "pg-node2", "")),
		"PatroniFailoverRate":        set(growing(12), n("patroni_postgres_timeline", "pg-node1", "")),
		"PatroniFailsafeActive":      set(flat(1), n("patroni_failsafe_mode_is_active", "pg-node1", "")),
		"PatroniNoFailoverCandidate": set(flat(2<<20), replica("pg-node2"), replica("pg-node3")),

		"PgDown":                          set(flat(0), n("pg_up", "pg-node1", "")),
		"PgReplicationLagSeconds":         set(flat(60), n("pg_replication_lag_seconds", "pg-node2", "")),
		"PgReplicationLagSecondsCritical": set(flat(600), n("pg_replication_lag_seconds", "pg-node2", "")),
		"PgArchiveFailing":                set(perMin(1), n("pg_stat_archiver_failed_count", "pg-node1", "")),
		"PgSlotRetainedBytes":             set(flat(60*gb), n("pgforge_pg_replication_slot_retained_bytes", "pg-node1", `slot="dr_site"`)),
		"ReplicaWalLow":                   set(flat(15*gb), n("pgforge_replica_wal_left_bytes", "pg-node1", `slot="pg_node2"`)),
		"ReplicaWalLowCritical":           set(flat(1200), n("pgforge_replica_wal_left_seconds", "pg-node1", `slot="pg_node2"`)),
		"WalArchiveGap":                   set(flat(3), n("pgforge_archive_missing_segments", "repo", `repo="1"`)),
		"WalArchiveStalled":               set(ago(2*3600), n("pgforge_archive_newest_timestamp_seconds", "repo", `repo="1"`)),
		"LogicalBackupFailed":             set(flat(0), n("pgforge_logical_backup_last_run_ok", "repo", `schedule="nightly"`)),
		"ReplicaWalMissing":               set(flat(0), n("pgforge_replica_streamable", "pg-node1", `slot="pg_node2"`)),
		"PgConnectionsUsage":              set(flat(170), n("pg_stat_activity_count", "pg-node1", `state="active"`)),
		"PgConnectionsUsageCritical":      set(flat(195), n("pg_stat_activity_count", "pg-node1", `state="active"`)),
		"PgXidAge":                        set(flat(1.2e9), n("pg_database_wraparound_age_datfrozenxid_seconds", "pg-node1", `datname="app"`)),
		"PgChecksumFailures":              set(flat(1), p("checksum_failures_total")),
		"PgbouncerMaxWait":                set(flat(9), n("pgbouncer_pools_client_maxwait_seconds", "pg-node1", `database="app"`)),
		"PgUnexpectedRestart":             set(step(1.7e9, 1.8e9), p("start_time_seconds")),
		"PgReplicationLagBytes":           set(flat(100<<20), replica("pg-node2")),
		"PgReplicationLagBytesCritical":   set(flat(2*gb), replica("pg-node2")),
		"PgReplicaCountLow":               {replica("pg-node2"): nil},
		"PgSyncRepWaiters":                set(flat(2), p("sync_waiters")),
		"PgRecoveryConflicts":             set(perMin(20), n("pg_stat_database_conflicts", "pg-node2", `datname="app"`)),
		"PgSlotInactive":                  set(flat(0), n("pgforge_pg_replication_slot_active", "pg-node1", `slot="pg_node2"`)),
		"PgSlotLost":                      set(flat(1), n("pgforge_pg_replication_slot_lost", "pg-node1", `slot="pg_node2"`)),
		"PgArchiveLagSeconds":             set(flat(900), p("archive_oldest_ready_seconds")),
		"PgWalDirSize":                    set(flat(75*gb), p("wal_dir_bytes")),
		"PgWalDirSizeCritical":            set(flat(90*gb), p("wal_dir_bytes")),
		"PgWalRateHigh": set(func(_, m float64) float64 {
			if m < -20 {
				return 60 * (m + 10000) * (1 << 20)
			}
			return (60*9980 + 1200*(m+20)) * (1 << 20)
		}, p("wal_position_bytes")),
		"PgCheckpointsRequested":    set(perMin(0.5), n("pg_stat_checkpointer_num_requested_total", "pg-node1", "")),
		"PgbouncerClientsNearLimit": set(flat(900), n("pgbouncer_used_clients", "pg-node1", "")),
		"PgLongRunningTx":           set(flat(1200), p("longest_transaction_seconds")),
		"PgLongRunningTxCritical":   set(flat(4000), p("longest_transaction_seconds")),
		"PgIdleInTransaction":       set(flat(400), p("idle_in_transaction_seconds")),
		"PgBlockedSessions":         set(flat(9), p("blocked_sessions")),
		"PgDeadlocksRate":           set(perMin(2), n("pg_stat_database_deadlocks", "pg-node1", `datname="app"`)),
		"PgOldestXminAge":           set(flat(4000), p("oldest_xmin_seconds")),
		"PgDeadTuplesRatio":         set(flat(5e5), n("pgforge_pg_table_dead_rows", "pg-node1", `datname="app",table="public.t"`)),
		"PgTempFilesHigh":           set(perMin(60*60<<20), n("pg_stat_database_temp_bytes", "pg-node1", `datname="app"`)),
		"ConfigFileError":           set(flat(1), p("config_file_errors")),
		"PgLogVolumeHigh":           set(flat(12*gb), n("pgforge_log_dir_bytes", "pg-node1", `service="postgres"`)),
		"PgbouncerClientsWaiting":   set(flat(3), n("pgbouncer_pools_client_waiting_connections", "pg-node1", `database="app"`)),

		"EtcdNoLeader":          set(flat(0), n("etcd_server_has_leader", "pg-node1", "")),
		"EtcdMemberDown":        set(flat(0), n("up", "pg-node1", `job="etcd"`)),
		"EtcdDbSize":            set(flat(1.9e9), n("etcd_mvcc_db_total_size_in_bytes", "pg-node1", "")),
		"EtcdNoQuorum":          set(flat(0), n("up", "pg-node1", `job="etcd"`), n("up", "pg-node2", `job="etcd"`)),
		"EtcdLeaderChanges":     set(growing(3), n("etcd_server_leader_changes_seen_total", "pg-node1", "")),
		"EtcdSlowFsync":         fsync(90, 100, 100),
		"EtcdSlowFsyncCritical": fsync(50, 90, 100),
		"EtcdAlarmActive":       set(flat(1), n("pgforge_etcd_alarm", "pg-node1", `alarm="NOSPACE"`)),

		"HaproxyBackendNoServer": set(flat(0), n("haproxy_backend_active_servers", "lb-a", `proxy="pg_rw"`)),
		"HaproxyDown":            set(flat(0), n("up", "lb-a", `job="haproxy"`)),
		"HaproxyAllDown":         set(flat(0), n("up", "lb-a", `job="haproxy"`), n("up", "lb-b", `job="haproxy"`)),
		"HaproxyRoPoolDegraded":  set(flat(1), n("haproxy_backend_active_servers", "lb-a", `proxy="pg_ro_replicas"`)),
		"HaproxySessionsHigh":    set(flat(1900), n("haproxy_frontend_current_sessions", "lb-a", `proxy="pg_rw"`)),
		"VipMissing":             set(flat(0), n("pgforge_vip_held", "lb-a", `vip="10.10.0.100"`)),
		"VipDuplicate":           set(flat(1), n("pgforge_vip_held", "lb-b", `vip="10.10.0.100"`)),
		"VipTransitionsHigh":     set(flap, n("pgforge_vip_held", "lb-b", `vip="10.10.0.100"`)),

		"NodeMemoryCritical":     set(flat(2*gb), n("node_memory_MemAvailable_bytes", "pg-node1", "")),
		"NodeMemoryWillRunOut":   set(func(_, m float64) float64 { return 10*gb - m*gb/6 }, n("node_memory_MemAvailable_bytes", "pg-node1", "")),
		"NodeSwapInUse":          set(flat(2*gb), n("node_memory_SwapFree_bytes", "pg-node1", "")),
		"NodeDown":               set(flat(0), n("up", "repo", `job="node"`), n("up", "repo", `job="agent"`)),
		"NodeDiskUsage":          set(flat(12*gb), n("node_filesystem_avail_bytes", "repo", fs)),
		"NodeDiskUsageCritical":  set(flat(5*gb), n("node_filesystem_avail_bytes", "repo", fs)),
		"NodeDiskWillFill":       set(func(_, m float64) float64 { return 20*gb - m*gb/6 }, n("node_filesystem_avail_bytes", "repo", fs)),
		"NodeOomKill":            set(step(3, 4), n("node_vmstat_oom_kill", "pg-node1", "")),
		"NodeClockSkew":          set(flat(-2), n("node_timex_offset_seconds", "pg-node1", "")),
		"CertExpiresSoon":        set(ago(-3*86400), n("pgforge_cert_expiry_timestamp_seconds", "repo", `path="/app/x.crt"`)),
		"CertExpiresSoonWarning": set(ago(-20*86400), n("pgforge_cert_expiry_timestamp_seconds", "repo", `path="/app/x.crt"`)),
		"ConfigDrift":            set(flat(2), `pgforge_config_drift_items{cluster="main",kind="dcs"}`),
		"DriftCheckFailing":      set(ago(3600), `pgforge_config_drift_checked_timestamp_seconds{cluster="main"}`),
		"AgentDown":              set(flat(0), n("up", "repo", `job="agent"`)),
		"AgentCollectionStale":   set(ago(900), n("pgforge_monitor_collected_timestamp_seconds", "repo", `part="fast"`)),
		"DockerDaemonDown":       set(flat(0), n("pgforge_docker_up", "repo", "")),
		"ContainerDown":          set(flat(0), n("pgforge_container_running", "repo", ct)),
		"ContainerRestartLoop":   set(perMin(1), n("pgforge_container_restarts_total", "repo", ct)),
		"ContainerUnhealthy":     set(flat(0), n("pgforge_container_healthy", "repo", ct)),
		"FirewallDrift":          set(flat(0), n("pgforge_firewall_loaded", "repo", `backend="nftables"`)),
		"UnexpectedOpenPort":     set(flat(1), n("pgforge_container_published_port", "repo", `container="x",port="80/tcp",host_port="80"`)),
		"NodeCpuHigh":            set(perMin(3), n("node_cpu_seconds_total", "pg-node1", `mode="idle",cpu="0"`)),
		"NodeMemoryPressure":     set(flat(2*gb), n("node_memory_MemAvailable_bytes", "pg-node1", "")),
		"NodeInodesFree":         set(flat(1e6), n("node_filesystem_files_free", "repo", fs)),
		"NodeInodesFreeCritical": set(flat(1e5), n("node_filesystem_files_free", "repo", fs)),
		"NodeIoLatency":          set(perMin(300), n("node_disk_write_time_seconds_total", "pg-node1", `device="sda"`)),
		"NodeNetworkErrors":      set(perMin(600), n("node_network_receive_errs_total", "pg-node1", `device="eth0"`)),
		"NodeClockUnsynced":      set(flat(0), n("node_timex_sync_status", "repo", "")),

		"BackupFullTooOld":       set(ago(9*86400), n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="full"`)),
		"BackupAnyTooOld":        set(ago(30*3600), n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="full"`), n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="diff"`), n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="incr"`)),
		"BackupFailed":           set(flat(0), n("pgforge_backup_last_run_ok", "repo", `repo="1",kind="diff"`)),
		"RestoreTestFailed":      set(flat(0), n("pgforge_backup_last_run_ok", "repo", `repo="1",kind="restore-test"`)),
		"RestoreTestStale":       set(ago(20*86400), n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="restore-test"`)),
		"MinioDown":              set(flat(0), n("pgforge_minio_up", "repo", "")),
		"RepoDiskUsage":          set(flat(200*gb), n("pgforge_repo_fs_avail_bytes", "repo", `repo="1"`)),
		"RepoDiskUsageCritical":  set(flat(100*gb), n("pgforge_repo_fs_avail_bytes", "repo", `repo="1"`)),
		"RepoDiskWillFill":       set(func(_, m float64) float64 { return 500*gb - m*gb/10 }, n("pgforge_repo_fs_avail_bytes", "repo", `repo="1"`)),
		"AlertWatcherCannotSend": set(flat(0), n("pgforge_alert_watch_receiver_ok", "lb-a", `channel="webhook"`)),
		"DiskGuardEngaged":       set(flat(1), n("pgforge_diskguard_engaged", "pg-node1", "")),
		"DiskGuardFailing":       set(ago(900), n("pgforge_diskguard_checked_timestamp_seconds", "pg-node1", "")),
		"ChaosFaultNotUndone":    set(flat(1), n("pgforge_chaos_undo_failed", "pg-node1", "")),

		"TsdbJobFailing":            set(flat(1), n("pgforge_tsdb_job_failed", "pg-node1", ts)),
		"TsdbPolicyPaused":          set(flat(1), n("pgforge_tsdb_job_paused", "pg-node1", ts)),
		"TsdbJobsLagging":           set(flat(4000), n("pgforge_tsdb_job_late_seconds", "pg-node1", ts)),
		"TsdbUncompressedBacklog":   set(flat(12), n("pgforge_tsdb_uncompressed_chunks", "pg-node1", `datname="app",hypertable="public.h"`)),
		"TableConversionUnfinished": set(flat(0), n("pgforge_convert_running", "pg-node1", `datname="app",table="public.t"`)),
		"TsdbBgwExhausted":          set(flat(15), p("background_workers")),
		"TsdbCaggStale":             set(flat(9000), n("pgforge_tsdb_job_since_success_seconds", "pg-node1", ts)),
		"ConfigApplyFailed":         set(flat(0), `pgforge_config_last_apply_ok{cluster="main"}`),
		"ServerLeftBehind":          set(ago(2*86400), `pgforge_config_left_behind_since_timestamp_seconds{cluster="main"}`),

		"DrTwoPrimaries":         set(flat(1), `pgforge_dr_replaced_site_running{cluster="main"}`),
		"DrRoleChangeUnfinished": set(flat(1), `pgforge_dr_role_change_unfinished{cluster="main"}`),
		"MigrationStalled":       set(flat(1), `pgforge_migration_stalled{cluster="main",source="old"}`),
		"ClusterWriteFailed":     set(flat(0), `pgforge_probe_up{cluster="main",service="rw"}`),
		"ClusterReadFailed":      set(flat(0), `pgforge_probe_up{cluster="main",service="ro"}`),
		"ClusterSlowForClients":  set(flat(2), `pgforge_probe_duration_seconds{cluster="main",service="rw"}`),
		"RegistryDiskFilling":    set(flat(0.8), `pgforge_registry_disk_used_ratio{cluster="main"}`),
		"RegistryDiskFull":       set(flat(0.95), `pgforge_registry_disk_used_ratio{cluster="main"}`),
		"ControllerStandbyStale": set(ago(3600), `pgforge_controller_standby_last_sync_timestamp_seconds{standby="ctl2"}`),
		"ControllerBackupStale":  set(ago(3*86400), `pgforge_controller_backup_timestamp_seconds{job="pgforge-controller"}`),
		"ControllerFenced":       set(flat(1), `pgforge_controller_role{role="fenced"}`),
		"ControllerDown":         set(flat(0), `up{job="pgforge-controller"}`),
		"AlertDeliveryFailing":   set(perMin(1), `alertmanager_notifications_failed_total{integration="webhook",job="alertmanager"}`),
		"AlertRulesFailing":      set(perMin(1), `vmalert_alerting_rules_errors_total{job="vmalert",alertname="x"}`),
		"MonitoringServiceDown":  set(flat(0), `up{job="alertmanager"}`),
		"AuditExportFailing":     set(flat(3), `pgforge_audit_export_failures{sink="syslog"}`),
	}
	// lost is what the controller sees of pg-node3 while its link is cut.
	lost := series{}
	for k := range healthySeries() {
		switch {
		case strings.HasPrefix(k, "up{") && strings.Contains(k, `node="pg-node3"`):
			lost[k] = flat(0)
		case strings.Contains(k, `node="pg-node3"`) || strings.Contains(k, `replica="pg-node3"`):
			lost[k] = nil
		}
	}
	lost[n("pgforge_pg_replication_slot_active", "pg-node1", `slot="pg_node3"`)] = flat(0)
	lost[n("pgforge_pg_replication_slot_lost", "pg-node1", `slot="pg_node3"`)] = flat(1)
	lost[n("pgforge_replica_streamable", "pg-node1", `slot="pg_node3"`)] = flat(0)
	oldBackup := maps.Clone(cases["BackupFullTooOld"])
	maps.Copy(oldBackup, cases["BackupAnyTooOld"])
	running := n("pgforge_backup_running", "repo", "")
	plus := func(s series, k string, f func(now, m float64) float64) series {
		s = maps.Clone(s)
		s[k] = f
		return s
	}
	// Whole situations: exactly these alerts match, and no other.
	situations := []struct {
		name  string
		exprs map[string]string
		over  series
		days  int
		want  []string
	}{
		{"weak link cut", weakExprs, lost, 2, []string{"PgSlotInactive", "WeakNodeDown"}},
		{"weak replica far behind", weakExprs, set(flat(5000), n("pg_replication_lag_seconds", "pg-node3", ""), replica("pg-node3")), 2, []string{"WeakReplicaBehind"}},
		{"PostgreSQL down behind a weak link", weakExprs, set(flat(0), n("pg_up", "pg-node3", "")), 2, []string{"PgDown"}},
		{"late backup is running", exprs, plus(oldBackup, running, step(0, 1)), 4, nil},
		{"backup runs for days", exprs, plus(set(ago(80*3600), slices.Collect(maps.Keys(cases["BackupAnyTooOld"]))...), running, flat(1)), 4, []string{"BackupAnyTooOld"}},
		{"first backup is running", exprs, series{n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="full"`): nil, running: step(0, 1)}, 4, nil},
		{"no full backup", exprs, series{n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="full"`): nil}, 2, []string{"BackupFullTooOld"}},
		{"backup fills the disk", exprs, plus(cases["NodeDiskWillFill"], running, flat(1)), 2, nil},
		{"restore never tested", exprs, series{n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="restore-test"`): nil}, 15, []string{"RestoreTestStale"}},
		{"new cluster, restore not tested yet", exprs, series{n("pgforge_backup_last_success_timestamp_seconds", "repo", `repo="1",kind="restore-test"`): nil}, 2, nil},
	}
	// Things that look like a problem but must stay quiet.
	quiet := map[string]series{
		"PgUnexpectedRestart": { // a PGForge job restarted it
			p("start_time_seconds"):               step(1.7e9, 1.8e9),
			`pgforge_job_running{cluster="main"}`: step(1, 0),
		},
		"AgentDown":     cases["NodeDown"],                                         // NodeDown says it
		"NodeSwapInUse": set(flat(0), n("node_memory_SwapFree_bytes", "repo", "")), // no database there
	}

	out, err := exec.Command("docker", "run", "-d", "--rm", "-p", "127.0.0.1::8428", image, "-retentionPeriod=10y", "-search.latencyOffset=0s",
		"-search.maxStalenessInterval=5m", "-search.disableCache").CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v: %s", err, out)
	}
	id := strings.TrimSpace(string(out[bytes.LastIndexByte(bytes.TrimSpace(out), '\n')+1:]))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })
	out, err = exec.Command("docker", "port", id, "8428/tcp").Output()
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + strings.TrimSpace(string(out))
	get := func(path string) (string, error) {
		res, err := http.Get(base + path)
		if err != nil {
			return "", err
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err == nil && res.StatusCode != http.StatusOK {
			err = fmt.Errorf("%s: %s", res.Status, b)
		}
		return string(b), err
	}
	for i := 0; ; i++ {
		if _, err := get("/health"); err == nil {
			break
		} else if i > 100 {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Every case gets its own days in the past, far enough apart that no
	// rule sees the case before it.
	const slot = 20 * 24 * time.Hour
	start := time.Now().Add(-9 * 365 * 24 * time.Hour).Truncate(time.Minute)
	load := func(i int, over series, days int) time.Time {
		at := start.Add(time.Duration(i) * slot)
		s := healthySeries()
		maps.Copy(s, over)
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for k, f := range s {
			if f == nil {
				continue
			}
			name, rest, _ := strings.Cut(strings.TrimSuffix(k, "}"), "{")
			metric := map[string]string{"__name__": name}
			for _, l := range strings.Split(rest, `",`) {
				lk, lv, _ := strings.Cut(l, `="`)
				metric[lk] = strings.TrimSuffix(lv, `"`)
			}
			// A point per minute for two hours, before that one per 5 minutes.
			var vals []float64
			var tss []int64
			for m := -days * 24 * 60; m <= 0; m++ {
				if m < -120 && m%5 != 0 {
					continue
				}
				vals = append(vals, f(float64(at.Unix()), float64(m)))
				tss = append(tss, at.Add(time.Duration(m)*time.Minute).UnixMilli())
			}
			if err := enc.Encode(map[string]any{"metric": metric, "values": vals, "timestamps": tss}); err != nil {
				t.Fatal(err)
			}
		}
		res, err := http.Post(base+"/api/v1/import", "application/json", &buf)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusNoContent {
			t.Fatalf("import: %s", res.Status)
		}
		return at
	}
	query := func(expr string, at time.Time) string {
		body, err := get("/api/v1/query?" + url.Values{"query": {expr}, "time": {fmt.Sprint(at.Unix())}, "step": {"15s"}}.Encode())
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		var r struct {
			Data struct{ Result json.RawMessage }
		}
		if err := json.Unmarshal([]byte(body), &r); err != nil {
			t.Fatal(err)
		}
		if s := string(r.Data.Result); s != "[]" {
			return s
		}
		return ""
	}

	healthy := load(0, nil, 2)
	at := map[string]time.Time{}
	names := slices.Sorted(maps.Keys(exprs))
	for i, a := range names {
		if cases[a] == nil {
			t.Errorf("alert %s has no case here", a)
			continue
		}
		at[a] = load(i+1, cases[a], 2)
	}
	quietAt := map[string]time.Time{}
	for i, a := range slices.Sorted(maps.Keys(quiet)) {
		quietAt[a] = load(len(names)+1+i, quiet[a], 2)
	}
	situationAt := make([]time.Time, len(situations))
	for i, x := range situations {
		situationAt[i] = load(len(names)+len(quiet)+1+i, x.over, x.days)
	}
	res, err := http.Post(base+"/internal/force_flush", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	for _, a := range names {
		if r := query(exprs[a], healthy); r != "" {
			t.Errorf("%s matches on a healthy cluster: %s", a, r)
		}
		if cases[a] != nil && query(exprs[a], at[a]) == "" {
			t.Errorf("%s does not match on its problem: %s", a, exprs[a])
		}
	}
	for a, when := range quietAt {
		if r := query(exprs[a], when); r != "" {
			t.Errorf("%s matches where it should stay quiet: %s", a, r)
		}
	}
	for i, x := range situations {
		var got []string
		for _, a := range slices.Sorted(maps.Keys(x.exprs)) {
			if query(x.exprs[a], situationAt[i]) != "" {
				got = append(got, a)
			}
		}
		if !slices.Equal(got, x.want) {
			t.Errorf("%s: %v match, want %v", x.name, got, x.want)
		}
	}
}

// ruleExprs are the rendered alert expressions by name.
func ruleExprs(t *testing.T, c *spec.Cluster) map[string]string {
	t.Helper()
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	exprs := map[string]string{}
	for _, file := range []string{"main.yml", controllerRules} {
		var doc struct {
			Groups []struct {
				Rules []struct{ Alert, Expr string }
			}
		}
		if err := yaml.Unmarshal(find(all["controller"], "/app/vmalert/config/rules/"+file).Content, &doc); err != nil {
			t.Fatal(err)
		}
		for _, g := range doc.Groups {
			for _, r := range g.Rules {
				exprs[r.Alert] = r.Expr
			}
		}
	}
	return exprs
}
