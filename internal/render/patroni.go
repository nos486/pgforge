package render

import (
	"fmt"
	"sort"
	"strconv"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

// omap is an ordered YAML mapping so rendered files keep a readable key order.
type omap []kv

type kv struct {
	K string
	V any
}

func (m omap) MarshalYAML() (any, error) {
	n := &yaml.Node{Kind: yaml.MappingNode}
	for _, e := range m {
		k := &yaml.Node{Kind: yaml.ScalarNode, Value: e.K}
		var v yaml.Node
		if err := v.Encode(e.V); err != nil {
			return nil, err
		}
		n.Content = append(n.Content, k, &v)
	}
	return n, nil
}

// sortedParams renders a parameter map as an ordered mapping with string values
// quoted only where YAML needs it. Numbers are kept as strings, which Patroni accepts.
func sortedParams(p map[string]string) omap {
	keys := make([]string, 0, len(p))
	for k := range p {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(omap, 0, len(keys))
	for _, k := range keys {
		out = append(out, kv{k, p[k]})
	}
	return out
}

func hostPort(ip string, port int) string { return ip + ":" + strconv.Itoa(port) }

// Patroni renders /app/postgres/config/patroni.yml for one DB server (plan §9.1).
func Patroni(c *spec.Cluster, s spec.Server) ([]byte, error) {
	params, err := ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	local, err := NodeParameters(s)
	if err != nil {
		return nil, err
	}
	ports := c.Network.Ports
	certs := "/etc/patroni/certs"

	var etcdHosts []string
	for _, e := range c.With(spec.RoleEtcd) {
		etcdHosts = append(etcdHosts, hostPort(e.IP, ports.EtcdClient))
	}

	hba := []string{
		"local   all             postgres                          peer",
		"local   all             all                               scram-sha-256",
		fmt.Sprintf("hostssl replication     replicator   %-20s scram-sha-256", c.Network.ClusterCIDR),
		fmt.Sprintf("hostssl all             rewind_user  %-20s scram-sha-256", c.Network.ClusterCIDR),
		"hostssl all             all          127.0.0.1/32         scram-sha-256",
	}
	hba = append(hba, c.ExtraHBA...)
	hba = append(hba, fmt.Sprintf("hostssl all             all          %-20s scram-sha-256", c.Network.ClusterCIDR))

	syncMode := any(c.Replication.SynchronousMode == "on")
	if c.Replication.SynchronousMode == "quorum" {
		syncMode = "quorum"
	}

	dcs := omap{
		{"ttl", 30},
		{"loop_wait", 10},
		{"retry_timeout", 10},
		{"maximum_lag_on_failover", c.Replication.MaxLagOnFailover},
		{"maximum_lag_on_syncnode", -1},
		{"primary_start_timeout", 300},
		{"primary_stop_timeout", 60},
		{"failsafe_mode", true},
		{"check_timeline", true},
		{"synchronous_mode", syncMode},
		{"synchronous_mode_strict", c.Replication.SynchronousStrict},
		{"synchronous_node_count", c.Replication.SynchronousNodes},
		{"member_slots_ttl", "30min"},
		{"postgresql", omap{
			{"use_pg_rewind", true},
			{"use_slots", true},
			{"parameters", sortedParams(params)},
			{"pg_hba", hba},
		}},
	}

	watchdog := omap{{"mode", c.Replication.Watchdog}}
	if c.Replication.Watchdog != "off" {
		watchdog = append(watchdog, kv{"device", "/dev/watchdog"}, kv{"safety_margin", 5})
	}

	// Patroni 4 rejects nofailover together with failover_priority;
	// failover_priority 0 is the same as nofailover: true.
	prio := s.FailoverPriority
	if s.NoFailover {
		prio = 0
	} else if prio <= 0 {
		prio = 1
	}

	doc := omap{
		{"scope", c.Scope()},
		{"namespace", "/pgforge/"},
		{"name", s.Name},
		{"log", omap{{"level", "INFO"}, {"dir", "/var/log/patroni"}, {"file_size", 52428800}, {"file_num", 6}}},
		{"restapi", omap{
			{"listen", hostPort(s.IP, ports.PatroniAPI)},
			{"connect_address", hostPort(s.IP, ports.PatroniAPI)},
			{"certfile", certs + "/patroni-api.crt"},
			{"keyfile", certs + "/patroni-api.key"},
			{"cafile", certs + "/ca.crt"},
			{"verify_client", "optional"},
			{"authentication", omap{{"username", "patroni"}, {"password", Secret("patroni_rest")}}},
		}},
		{"ctl", omap{
			{"certfile", certs + "/patroni-ctl.crt"},
			{"keyfile", certs + "/patroni-ctl.key"},
			{"cacert", certs + "/ca.crt"},
		}},
		{"etcd3", omap{
			{"hosts", etcdHosts},
			{"protocol", "https"},
			{"cacert", certs + "/ca.crt"},
			{"cert", certs + "/etcd-client.crt"},
			{"key", certs + "/etcd-client.key"},
		}},
		{"bootstrap", omap{
			{"dcs", dcs},
			{"initdb", []any{
				omap{{"encoding", "UTF8"}},
				omap{{"locale-provider", "icu"}},
				omap{{"icu-locale", "en-US"}},
				"data-checksums",
				omap{{"waldir", "/var/lib/postgresql/wal"}},
			}},
			{"post_bootstrap", "/etc/patroni/callbacks/post_bootstrap.sh"},
		}},
		{"postgresql", omap{
			{"listen", fmt.Sprintf("%s,127.0.0.1:%d", s.IP, ports.Postgres)},
			{"connect_address", hostPort(s.IP, ports.Postgres)},
			{"data_dir", "/var/lib/postgresql/data/pgdata"},
			{"bin_dir", fmt.Sprintf("/usr/lib/postgresql/%d/bin", c.PGMajor)},
			{"pgpass", "/run/patroni/pgpass"},
			{"authentication", omap{
				{"superuser", omap{{"username", "postgres"}, {"password", Secret("pg_superuser")}}},
				{"replication", omap{{"username", "replicator"}, {"password", Secret("pg_replication")}, {"sslmode", "verify-full"}, {"sslrootcert", certs + "/ca.crt"}}},
				{"rewind", omap{{"username", "rewind_user"}, {"password", Secret("pg_rewind")}, {"sslmode", "verify-full"}, {"sslrootcert", certs + "/ca.crt"}}},
			}},
			{"parameters", sortedParams(local)},
			{"create_replica_methods", []string{"pgbackrest", "basebackup"}},
			{"pgbackrest", omap{
				{"command", fmt.Sprintf("pgbackrest --stanza=%s --delta --process-max=%d restore", c.Backup.Stanza, c.Backup.ProcessMax)},
				{"keep_data", true},
				{"no_params", true},
				{"no_leader", true},
			}},
			{"basebackup", omap{{"checkpoint", "fast"}, {"max-rate", "200M"}}},
			{"recovery_conf", omap{{"restore_command", fmt.Sprintf(`pgbackrest --stanza=%s archive-get %%f "%%p"`, c.Backup.Stanza)}}},
			{"remove_data_directory_on_rewind_failure", false},
			{"remove_data_directory_on_diverged_timelines", false},
			{"callbacks", omap{{"on_role_change", "/etc/patroni/callbacks/on_role_change.sh"}}},
		}},
		{"watchdog", watchdog},
		{"tags", omap{
			{"noloadbalance", s.NoLoadBalance},
			{"nosync", s.NoSync},
			{"clonefrom", true},
			{"failover_priority", prio},
		}},
	}
	out, err := yaml.Marshal(doc)
	if err != nil {
		return nil, err
	}
	header := "# Rendered by PGForge. Manual edits are reported as drift (plan §8b.1).\n" +
		"# After bootstrap, bootstrap.dcs is ignored: cluster-wide settings change only via PATCH /config.\n"
	return append([]byte(header), out...), nil
}

// DynamicConfig returns the DCS dynamic configuration body that the controller
// sends with PATCH /config when cluster-wide settings change (plan §8b.1, §8b.4).
func DynamicConfig(c *spec.Cluster) (map[string]any, error) {
	params, err := ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	pp := make(map[string]any, len(params))
	for k, v := range params {
		pp[k] = v
	}
	return map[string]any{"postgresql": map[string]any{"parameters": pp}}, nil
}
