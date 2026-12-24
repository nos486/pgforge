package render

import (
	"fmt"
	"sort"
	"strings"

	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// SharedPreloadLibraries is the default preload list of plan §7.3. timescaledb
// must stay first.
const SharedPreloadLibraries = "timescaledb,pg_stat_statements,auto_explain,pgaudit,pg_cron,pg_wait_sampling"

// GlobalOnly lists parameters that Patroni passes on the postgres command line
// and that must be equal or larger on standbys: they can never be overridden
// per node (plan §8b.1 layer 4, §8b.3).
var GlobalOnly = map[string]bool{
	"max_connections": true, "max_worker_processes": true, "max_wal_senders": true,
	"max_replication_slots": true, "max_prepared_transactions": true,
	"max_locks_per_transaction": true, "wal_level": true, "wal_log_hints": true,
	"track_commit_timestamp": true,
}

// Managed lists parameters owned by PgFort/Patroni. They are rendered from the
// spec and cannot be set through the generic parameter editor (plan §8b.2).
var Managed = map[string]bool{
	"archive_command": true, "archive_mode": true, "restore_command": true,
	"ssl_cert_file": true, "ssl_key_file": true, "ssl_ca_file": true,
	"listen_addresses": true, "port": true, "cluster_name": true, "hot_standby": true,
	"data_directory": true, "hba_file": true, "ident_file": true, "config_file": true,
	"data_checksums": true, "allow_alter_system": true, "unix_socket_directories": true,
	"log_directory": true, "primary_conninfo": true, "primary_slot_name": true,
	"synchronous_standby_names": true, "timescaledb.telemetry_level": true,
	// These run a program as the postgres user, or take the place of archive_command.
	"archive_library": true, "archive_cleanup_command": true, "recovery_end_command": true,
	"ssl_passphrase_command": true, "ssl_passphrase_command_supports_reload": true,
	// A replica with a recovery target stops there. Restores set them for themselves.
	"recovery_target": true, "recovery_target_action": true, "recovery_target_inclusive": true,
	"recovery_target_lsn": true, "recovery_target_name": true, "recovery_target_time": true,
	"recovery_target_timeline": true, "recovery_target_xid": true,
}

// baseParameters are the non-memory defaults of plan §9.1.
func baseParameters(c *spec.Cluster) map[string]string {
	certs := "/etc/patroni/certs"
	return map[string]string{
		"allow_alter_system":                  "off",
		"superuser_reserved_connections":      "5",
		"password_encryption":                 "scram-sha-256",
		"ssl":                                 "on",
		"ssl_cert_file":                       certs + "/server.crt",
		"ssl_key_file":                        certs + "/server.key",
		"ssl_ca_file":                         certs + "/ca.crt",
		"ssl_min_protocol_version":            "TLSv1.2",
		"tcp_keepalives_idle":                 "60",
		"tcp_keepalives_interval":             "10",
		"tcp_keepalives_count":                "6",
		"idle_in_transaction_session_timeout": "10min",
		"shared_preload_libraries":            SharedPreloadLibraries,
		"timescaledb.telemetry_level":         "off",
		"timescaledb.license":                 c.TimescaleLicense,
		"cron.database_name":                  "postgres",
		"cron.use_background_workers":         "on",
		"cron.max_running_jobs":               fmt.Sprint(tune.CronMaxRunningJobs),
		"cron.timezone":                       c.Timezone,
		"pg_stat_statements.max":              "10000",
		"pg_stat_statements.track":            "top",
		"track_io_timing":                     "on",
		"auto_explain.log_min_duration":       "5s",
		"auto_explain.log_analyze":            "off",
		"auto_explain.sample_rate":            "0.1",
		"pgaudit.log":                         "ddl, role",
		"pgaudit.log_parameter":               "off",
		"postgis.gdal_enabled_drivers":        "DISABLE_ALL",
		"postgis.enable_outdb_rasters":        "off",
		"wal_level":                           c.WALLevel,
		"wal_log_hints":                       "on",
		"wal_compression":                     "zstd",
		"checkpoint_timeout":                  "15min",
		"checkpoint_completion_target":        "0.9",
		"wal_keep_size":                       "2GB",
		"max_slot_wal_keep_size":              "50GB",
		"max_wal_senders":                     "12",
		"max_replication_slots":               "12",
		"hot_standby":                         "on",
		"hot_standby_feedback":                "off",
		"max_standby_streaming_delay":         "30s",
		"max_standby_archive_delay":           "60s",
		"wal_receiver_timeout":                "60s",
		"wal_sender_timeout":                  "20s", // a dead sync standby blocks commits for this long
		"synchronous_commit":                  "on",
		"archive_mode":                        "on",
		"archive_timeout":                     "300s",
		"archive_command":                     archiveCommand(c),
		"autovacuum_vacuum_cost_limit":        "2000",
		"autovacuum_naptime":                  "15s",
		"autovacuum_vacuum_scale_factor":      "0.05",
		"autovacuum_analyze_scale_factor":     "0.02",
		"log_autovacuum_min_duration":         "10s",
		"logging_collector":                   "on",
		"log_destination":                     "stderr",
		"log_directory":                       "/var/log/postgresql",
		"log_filename":                        "postgresql-%a-%H.log",
		"log_rotation_age":                    "1h",
		"log_rotation_size":                   "0",
		"log_truncate_on_rotation":            "on",
		"log_file_mode":                       "0640",
		"log_line_prefix":                     "%m [%p] %q%u@%d/%a %h ",
		"log_min_duration_statement":          "1s",
		"log_checkpoints":                     "on",
		"log_lock_waits":                      "on",
		"log_temp_files":                      "64MB",
		"log_connections":                     "off",
		"log_disconnections":                  "off",
		"log_statement":                       "ddl",
		"log_replication_commands":            "on",
		"log_recovery_conflict_waits":         "on",
		"random_page_cost":                    "1.1",
		"effective_io_concurrency":            "200",
		"jit":                                 "off",
	}
}

// ClusterParameters returns the cluster-wide PostgreSQL parameters: plan
// defaults, then the RAM-based recommendation for the smallest promotable node,
// then the operator's explicit values. Managed parameters cannot be overridden.
func ClusterParameters(c *spec.Cluster) (map[string]string, error) {
	p := baseParameters(c)
	ram := c.MinRAMMB()
	if ram == 0 {
		ram = 8 * 1024
	}
	for k, v := range tune.Recommend(ram) {
		p[k] = v
	}
	if c.ServersInUse && p["huge_pages"] == "on" {
		p["huge_pages"] = "try" // none are reserved there
	}
	var errs []string
	for k, v := range c.Parameters {
		if Managed[k] && k != "cron.timezone" {
			errs = append(errs, fmt.Sprintf("%s is managed by PgFort and cannot be set directly", k))
			continue
		}
		if k == "shared_preload_libraries" && !strings.HasPrefix(strings.TrimSpace(v), "timescaledb") {
			errs = append(errs, "shared_preload_libraries must start with timescaledb")
			continue
		}
		p[k] = v
	}
	if len(errs) > 0 {
		sort.Strings(errs)
		return nil, fmt.Errorf("parameters: %s", strings.Join(errs, "; "))
	}
	// Recompute the worker floor if the operator changed worker inputs but not the total.
	if _, set := c.Parameters["max_worker_processes"]; !set {
		need := tune.RequiredWorkers(p)
		// The value is the same on every server, so it covers the server
		// whose own overrides ask for the most workers.
		for _, s := range c.With(spec.RoleDB) {
			need = max(need, tune.RequiredWorkers(merge(p, s.Overrides)))
		}
		p["max_worker_processes"] = fmt.Sprint(need)
	}
	return p, nil
}

func merge(p, over map[string]string) map[string]string {
	out := make(map[string]string, len(p)+len(over))
	for k, v := range p {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// ServerParameters returns the parameters PostgreSQL runs with on s: the
// cluster-wide ones with the server's overrides on top.
func ServerParameters(c *spec.Cluster, s spec.Server) (map[string]string, error) {
	p, err := ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	node, err := NodeParameters(s)
	if err != nil {
		return nil, err
	}
	return merge(p, node), nil
}

// NodeParameters returns the per-node local parameters rendered into
// patroni.yml (layer 2 of plan §8b.1).
func NodeParameters(s spec.Server) (map[string]string, error) {
	p := map[string]string{"unix_socket_directories": "/var/run/postgresql"}
	if s.ReadServer != nil {
		p["max_standby_streaming_delay"] = spec.ReadServerDelay
	}
	var errs []string
	for k, v := range s.Overrides {
		if GlobalOnly[k] {
			errs = append(errs, fmt.Sprintf("%s is cluster-wide only and cannot be overridden on %s", k, s.Name))
			continue
		}
		if Managed[k] {
			errs = append(errs, fmt.Sprintf("%s is managed by PgFort", k))
			continue
		}
		p[k] = v
	}
	if len(errs) > 0 {
		sort.Strings(errs)
		return nil, fmt.Errorf("node %s: %s", s.Name, strings.Join(errs, "; "))
	}
	return p, nil
}

// InitDBArgs are the initdb options of every PgFort cluster (patroni.yml
// bootstrap.initdb); a major upgrade creates the new cluster with the same.
func InitDBArgs() []string {
	return []string{"--encoding=UTF8", "--locale-provider=icu", "--icu-locale=en-US", "--data-checksums"}
}
