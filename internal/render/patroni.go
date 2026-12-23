package render

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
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

// dcsSection is the cluster-wide Patroni configuration kept in the DCS
// (bootstrap.dcs at initialisation, PATCH /config afterwards).
func dcsSection(c *spec.Cluster, params map[string]string) omap {
	syncMode := any(c.Replication.SynchronousMode == "on")
	if c.Replication.SynchronousMode == "quorum" {
		syncMode = "quorum"
	}
	p := c.Patroni
	m := omap{
		{"ttl", p.TTL},
		{"loop_wait", p.LoopWait},
		{"retry_timeout", p.RetryTimeout},
		{"maximum_lag_on_failover", c.Replication.MaxLagOnFailover},
		{"maximum_lag_on_syncnode", -1},
		{"primary_start_timeout", p.PrimaryStartTimeout},
		{"primary_stop_timeout", p.PrimaryStopTimeout},
		{"failsafe_mode", p.Failsafe()},
		{"check_timeline", true},
		{"synchronous_mode", syncMode},
		{"synchronous_mode_strict", c.Replication.SynchronousStrict},
		{"synchronous_node_count", c.Replication.SynchronousNodes},
		{"member_slots_ttl", p.MemberSlotsTTL},
		{"postgresql", omap{
			{"use_pg_rewind", true},
			{"use_slots", true},
			{"parameters", sortedParams(params)},
			{"pg_hba", c.HBA()},
			{"pg_ident", spec.IdentMap},
		}},
	}
	if slot := c.DRSlot(); slot != "" {
		// Permanent physical slot for the DR site: Patroni keeps it on the
		// primary and on the replicas, so it survives a failover (§11.24).
		m = append(m, kv{"slots", omap{{slot, omap{{"type", "physical"}}}}})
	}
	if len(c.Network.MoveReaders) > 0 {
		// Patroni drops slots it does not know, also the one of the copy.
		m = append(m, kv{"ignore_slots", moveSlots})
	}
	if sc := standbyCluster(c); sc != nil {
		m = append(m, kv{"standby_cluster", sc})
	}
	return m
}

var moveSlots = []any{omap{{"type", "logical"}, {"plugin", "pgoutput"}}}

// StaleDCS names what PGForge put into the DCS for a role or a move that c no
// longer has: the slots, which hold WAL that nobody reads, and ignore_slots.
func StaleDCS(c *spec.Cluster, live map[string]any) (slots []string, ignore bool) {
	names := []string{spec.DefaultDRSlot}
	if so := c.DR.StandbyOf; so != nil && so.SlotName != "" && so.SlotName != spec.DefaultDRSlot {
		names = append(names, so.SlotName)
	}
	have, _ := live["slots"].(map[string]any)
	for _, n := range names {
		if _, ok := have[n]; ok && n != c.DRSlot() {
			slots = append(slots, n)
		}
	}
	if len(c.Network.MoveReaders) == 0 && live["ignore_slots"] != nil {
		a, _ := json.Marshal(live["ignore_slots"])
		b, _ := json.Marshal(plain(moveSlots))
		ignore = bytes.Equal(a, b)
	}
	return slots, ignore
}

// plain converts ordered maps to map[string]any for JSON bodies.
func plain(v any) any {
	switch x := v.(type) {
	case omap:
		m := make(map[string]any, len(x))
		for _, e := range x {
			m[e.K] = plain(e.V)
		}
		return m
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = plain(e)
		}
		return out
	case []string:
		out := make([]any, len(x))
		for i, s := range x {
			out[i] = s
		}
		return out
	default:
		return v
	}
}

// DCSSettings is the DCS configuration without postgresql.parameters, which
// the parameter editor owns (plan §8b.4): Patroni timing, failover and
// synchronous settings, and pg_hba. A component rollout PATCHes it.
func DCSSettings(c *spec.Cluster) map[string]any {
	m := plain(dcsSection(c, map[string]string{})).(map[string]any)
	pg := m["postgresql"].(map[string]any)
	delete(pg, "parameters")
	return m
}

// DCSConfig is the whole cluster-wide configuration as Patroni keeps it in
// the DCS, for a cluster that starts again on data it already has.
func DCSConfig(c *spec.Cluster) ([]byte, error) {
	params, err := ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	return json.Marshal(plain(dcsSection(c, params)))
}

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

	dcs := dcsSection(c, params)

	watchdog := omap{{"mode", c.Replication.Watchdog}}
	if c.Replication.Watchdog != "off" {
		watchdog = append(watchdog, kv{"device", "/dev/watchdog"}, kv{"safety_margin", 5})
	}

	// Patroni 4 rejects nofailover together with failover_priority;
	// failover_priority 0 is the same as nofailover: true.
	prio := s.FailoverPriority
	if !s.Promotable() {
		prio = 0
	} else if prio <= 0 {
		prio = 1
	}

	keep := "" // see clone_replica.sh
	if s.WeakNetwork {
		keep = " --keep-trying"
	}

	doc := omap{
		{"scope", c.Scope()},
		{"namespace", "/pgforge/"},
		{"name", s.Name},
		{"log", omap{{"level", c.Patroni.LogLevel}, {"dir", "/var/log/patroni"}, {"file_size", 52428800}, {"file_num", 6}}},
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
				omap{{"waldir", walDir(c)}},
			}},
			{"post_bootstrap", "/etc/patroni/callbacks/post_bootstrap.sh"},
		}},
		{"postgresql", append(omap{
			{"listen", fmt.Sprintf("%s,127.0.0.1:%d", s.IP, ports.Postgres)},
			{"connect_address", hostPort(s.IP, ports.Postgres)},
			{"data_dir", "/var/lib/postgresql/data/pgdata"},
			{"bin_dir", fmt.Sprintf("/usr/lib/postgresql/%d/bin", c.PGMajor)},
			{"pgpass", "/run/patroni/pgpass"},
			// Patroni's own connections: over TCP it would use "localhost", which
			// is not a name in the server certificate (sslmode verify-full).
			{"use_unix_socket", true},
			{"use_unix_socket_repl", true},
			{"authentication", omap{
				{"superuser", omap{{"username", "postgres"}, {"password", Secret("pg_superuser")}}},
				{"replication", omap{{"username", "replicator"}, {"password", Secret("pg_replication")}, {"sslmode", "verify-full"}, {"sslrootcert", certs + "/ca.crt"}}},
				{"rewind", omap{{"username", "rewind_user"}, {"password", Secret("pg_rewind")}, {"sslmode", "verify-full"}, {"sslrootcert", certs + "/ca.crt"}}},
			}},
			{"parameters", sortedParams(local)},
			{"create_replica_methods", replicaMethods(c)},
			{"pgbackrest", omap{
				{"command", fmt.Sprintf("%s restore%s --stanza=%s --delta --process-max=%d", cloneScript, keep, c.Backup.Stanza, c.Backup.ProcessMax)},
				{"keep_data", true},
				{"no_leader", true},
			}},
			{CloneMethod, omap{{"command", cloneScript + " basebackup"}, {"keep_data", true}}},
			// Patroni's own method, for "reinit --from-leader".
			{"basebackup", omap{{"checkpoint", "fast"}, {"max-rate", "200M"}, {"waldir", walDir(c)}}},
			{"remove_data_directory_on_rewind_failure", false},
			{"remove_data_directory_on_diverged_timelines", false},
			{"callbacks", omap{{"on_role_change", "/etc/patroni/callbacks/on_role_change.sh"}}},
		}, append(recoveryConf(c), drReplicaMethod(c)...)...)},
		{"watchdog", watchdog},
		{"tags", omap{
			{"noloadbalance", s.NoLoadBalance},
			{"nosync", !s.SyncEligible()},
			{"clonefrom", !s.WeakNetwork}, // new replicas never copy the database over a weak link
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

// CloneMethod copies a running server with pg_basebackup. Unlike Patroni's
// basebackup it can also replace data whose WAL is on the mount point itself.
const CloneMethod = "pgforge_basebackup"

const (
	cloneScript     = "/etc/patroni/callbacks/clone_replica.sh"
	cloneScriptHost = "/app/postgres/config/callbacks/clone_replica.sh"
	patroniFile     = "/app/postgres/config/patroni.yml"
)

// WithCloneScript adds the script that patroni.yml calls, when some of a
// server's files are written and patroni.yml is one of them: a server set up
// by an older PGForge may not have it yet.
func WithCloneScript(some, all []File) []File {
	has := func(p string) bool {
		return slices.ContainsFunc(some, func(f File) bool { return f.Path == p })
	}
	if !has(patroniFile) || has(cloneScriptHost) {
		return some
	}
	for _, f := range all {
		if f.Path == cloneScriptHost {
			return append([]File{f}, some...)
		}
	}
	return some
}

// walDir is a directory on the WAL mount, not the mount point: Patroni and
// PostgreSQL's tools remove and create it.
func walDir(c *spec.Cluster) string { return fmt.Sprintf("/var/lib/postgresql/wal/pg%d", c.PGMajor) }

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
