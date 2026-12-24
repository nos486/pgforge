// Package spec holds the cluster desired-state model that the wizard produces and
// the controller stores (plan §8, §8b). It also implements the hard topology
// rules of plan §3.1: a spec that violates a blocker rule can never be applied.
package spec

import (
	"fmt"
	"github.com/nos486/pgfort/internal/cron"
	"net/netip"
	"os"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/version"
	"github.com/nos486/pgfort/internal/window"
)

// Role is a function a server performs in the cluster.
type Role string

const (
	RoleDB         Role = "db"         // PostgreSQL + Patroni + PgBouncer
	RoleEtcd       Role = "etcd"       // DCS member
	RoleLB         Role = "lb"         // HAProxy + keepalived
	RoleController Role = "controller" // PgFort controller
	RoleRepo       Role = "repo"       // pgBackRest repository host
)

// Profile is a topology profile from plan §3.2.
type Profile string

const (
	ProfileLab            Profile = "lab"
	ProfileMinimalWitness Profile = "minimal-witness"
	ProfileMinimalHA      Profile = "minimal-ha"
	ProfileStandard       Profile = "standard"
	ProfileProduction     Profile = "production"
)

// Server is one host of the cluster.
type Server struct {
	Name string `yaml:"name" json:"name"`
	// IP is the address on the cluster/replication network. Every internal
	// service binds only to this address (plan §6.3).
	IP string `yaml:"ip" json:"ip"`
	// Interface carrying the VIP on LB nodes (e.g. eth0).
	Interface string `yaml:"interface,omitempty" json:"interface,omitempty"`
	Roles     []Role `yaml:"roles" json:"roles"`
	RAMMB     int    `yaml:"ram_mb,omitempty" json:"ram_mb,omitempty"`
	// OtherRAMMB is the part of RAMMB that stays for programs that are not
	// PgFort's (servers_in_use).
	OtherRAMMB int `yaml:"other_ram_mb,omitempty" json:"other_ram_mb,omitempty"`
	CPUs       int `yaml:"cpus,omitempty" json:"cpus,omitempty"`
	// ShmMB is the size of /dev/shm in the PostgreSQL container; 0 is
	// DefaultShmMB. A change recreates the container, in a rolling restart.
	ShmMB int `yaml:"shm_mb,omitempty" json:"shm_mb,omitempty"`
	// Patroni tags (plan §8b.7).
	NoFailover       bool `yaml:"nofailover,omitempty" json:"nofailover,omitempty"`
	NoLoadBalance    bool `yaml:"noloadbalance,omitempty" json:"noloadbalance,omitempty"`
	NoSync           bool `yaml:"nosync,omitempty" json:"nosync,omitempty"`
	FailoverPriority int  `yaml:"failover_priority,omitempty" json:"failover_priority,omitempty"`
	// WeakNetwork marks a database server behind a poor link (another
	// datacenter): it never confirms commits as a synchronous standby and is
	// never promoted automatically (replication.go).
	WeakNetwork bool `yaml:"weak_network,omitempty" json:"weak_network,omitempty"`
	// ReadServer sets the server apart for heavy reads of a few databases
	// (readserver.go).
	ReadServer *ReadServer `yaml:"read_server,omitempty" json:"read_server,omitempty"`
	// EtcdJoin marks an etcd member that joined a running etcd cluster
	// (initial-cluster-state: existing). PgFort sets it when it adds the
	// member (plan §11.12); a member of the first cluster leaves it unset.
	EtcdJoin bool `yaml:"etcd_join,omitempty" json:"etcd_join,omitempty"`
	// Firewall overrides network.firewall for this server, for clusters whose
	// servers do not all run firewalld (often the controller).
	Firewall string `yaml:"firewall,omitempty" json:"firewall,omitempty"`
	// Per-node PostgreSQL overrides (rendered into the local patroni.yml).
	Overrides map[string]string `yaml:"overrides,omitempty" json:"overrides,omitempty"`
	// PgBouncer holds the connection limits this server has of its own (tuning.go).
	PgBouncer PoolLimits `yaml:"pgbouncer,omitempty" json:"pgbouncer,omitzero"`
}

// Has reports whether the server has role r.
func (s Server) Has(r Role) bool {
	for _, x := range s.Roles {
		if x == r {
			return true
		}
	}
	return false
}

// PortsOn returns the ports server s listens on (plan §6.2), for the
// Prerequisites Doctor's "ports are free" check.
func (c *Cluster) PortsOn(s Server) []int {
	p := c.Network.Ports
	seen := map[int]bool{}
	var out []int
	add := func(ports ...int) {
		for _, x := range ports {
			if x > 0 && !seen[x] {
				seen[x] = true
				out = append(out, x)
			}
		}
	}
	add(p.Agent, p.NodeExporter)
	if s.Has(RoleDB) {
		add(p.Postgres, p.PgBouncer, p.PatroniAPI, p.PgBackRest, p.PostgresExporter, p.PgBouncerExporter)
	}
	if s.Has(RoleEtcd) {
		add(p.EtcdClient, p.EtcdPeer, p.EtcdMetrics)
	}
	if s.Has(RoleLB) {
		// HAProxy binds only the VIP, but a program that listens on every
		// address, or a published container port, takes the VIP's port too.
		add(p.HAStats, HAProxyHealthPort, p.RW, p.RO)
		if c.Network.EnableRWDirect {
			add(p.RWDirect)
		}
		if c.Entry.Enabled {
			add(c.Entry.Port, EntryPoolPort)
		}
		for _, o := range c.ReadServers() {
			add(o.ReadServer.Port)
		}
	}
	if s.Has(RoleRepo) {
		add(p.PgBackRest)
	}
	if s.Has(RoleController) {
		add(p.Registry)
	}
	if s.Has(RoleMinIO) {
		add(MinIOPort)
	}
	sort.Ints(out)
	return out
}

// Ports are the configurable port numbers of plan §6.2.
type Ports struct {
	RW          int `yaml:"rw" json:"rw"`
	RO          int `yaml:"ro" json:"ro"`
	RWDirect    int `yaml:"rw_direct" json:"rw_direct"`
	Postgres    int `yaml:"postgres" json:"postgres"`
	PgBouncer   int `yaml:"pgbouncer" json:"pgbouncer"`
	PatroniAPI  int `yaml:"patroni_api" json:"patroni_api"`
	EtcdClient  int `yaml:"etcd_client" json:"etcd_client"`
	EtcdPeer    int `yaml:"etcd_peer" json:"etcd_peer"`
	EtcdMetrics int `yaml:"etcd_metrics" json:"etcd_metrics"`
	PgBackRest  int `yaml:"pgbackrest" json:"pgbackrest"`
	HAStats     int `yaml:"haproxy_stats" json:"haproxy_stats"`
	Agent       int `yaml:"agent" json:"agent"`
	Registry    int `yaml:"registry" json:"registry"`
	// The exporters the controller reads metrics from.
	NodeExporter      int `yaml:"node_exporter" json:"node_exporter"`
	PostgresExporter  int `yaml:"postgres_exporter" json:"postgres_exporter"`
	PgBouncerExporter int `yaml:"pgbouncer_exporter" json:"pgbouncer_exporter"`
}

// DefaultPorts returns the port matrix of plan §6.2.
func DefaultPorts() Ports {
	return Ports{RW: 5432, RO: 5433, RWDirect: 5434, Postgres: 5432, PgBouncer: 6432,
		PatroniAPI: 8008, EtcdClient: 2379, EtcdPeer: 2380, EtcdMetrics: 2381,
		PgBackRest: 8432, HAStats: 7000, Agent: 9443, Registry: 5000,
		NodeExporter: 9100, PostgresExporter: 9187, PgBouncerExporter: 9127}
}

// Network describes the client/cluster/admin networks and the VIP.
type Network struct {
	VIP         string   `yaml:"vip" json:"vip"`
	VIPPrefix   int      `yaml:"vip_prefix" json:"vip_prefix"`
	VRID        int      `yaml:"vrid" json:"vrid"`
	ClusterCIDR string   `yaml:"cluster_cidr" json:"cluster_cidr"`
	ClientNets  []string `yaml:"client_nets" json:"client_nets"`
	AdminNets   []string `yaml:"admin_nets" json:"admin_nets"`
	// RegistryConsumerNets are servers outside the clusters that pull from
	// the internal registry with a consumer token (plan §13b.1); the
	// controller's firewall opens the registry port to them.
	RegistryConsumerNets []string `yaml:"registry_consumer_nets,omitempty" json:"registry_consumer_nets,omitempty"`
	// StandbyControllers are the addresses of warm standby controllers
	// (plan §11.15). Every server's firewall lets them in like the
	// controller, so a promoted one reaches the agents at once.
	StandbyControllers []string `yaml:"standby_controllers,omitempty" json:"standby_controllers,omitempty"`
	// EntrySources are the load balancers of the cluster whose shared address
	// (entry) leads to databases of this one. They may use the VIP.
	EntrySources []string `yaml:"entry_sources,omitempty" json:"entry_sources,omitempty"`
	// MoveReaders are the database servers of another cluster that copy a
	// database of this one while it moves there. They may use PostgreSQL as
	// MoveRole. PgFort sets it for the time of the move.
	MoveReaders    []string `yaml:"move_readers,omitempty" json:"move_readers,omitempty"`
	EnableRWDirect bool     `yaml:"enable_rw_direct" json:"enable_rw_direct"`
	Ports          Ports    `yaml:"ports" json:"ports"`
	// Firewall is the host firewall backend: "nftables" (default, the inet
	// pgfort table), "firewalld" (a pgfort policy next to the
	// organization's zones, plan §5b.4) or "none" (PgFort leaves the
	// firewall alone).
	Firewall string `yaml:"firewall,omitempty" json:"firewall,omitempty"`
}

// Replication is the replication / failover policy (wizard step 6).
type Replication struct {
	// SynchronousMode: "off", "on" or "quorum".
	SynchronousMode     string `yaml:"synchronous_mode" json:"synchronous_mode"`
	SynchronousStrict   bool   `yaml:"synchronous_strict" json:"synchronous_strict"`
	SynchronousNodes    int    `yaml:"synchronous_node_count" json:"synchronous_node_count"`
	MaxLagOnFailover    int64  `yaml:"maximum_lag_on_failover" json:"maximum_lag_on_failover"`
	ROMaxLag            string `yaml:"ro_max_lag" json:"ro_max_lag"`
	ROFallbackToPrimary bool   `yaml:"ro_fallback_to_primary" json:"ro_fallback_to_primary"`
	Watchdog            string `yaml:"watchdog" json:"watchdog"` // off, automatic, required
}

// Backup is the pgBackRest policy (wizard step 7).
type Backup struct {
	Stanza        string `yaml:"stanza" json:"stanza"`
	RetentionFull int    `yaml:"retention_full" json:"retention_full"`
	RetentionDiff int    `yaml:"retention_diff" json:"retention_diff"`
	ProcessMax    int    `yaml:"process_max" json:"process_max"`
	PushQueueMax  string `yaml:"archive_push_queue_max" json:"archive_push_queue_max"`
	FullSchedule  string `yaml:"full_schedule" json:"full_schedule"`
	DiffSchedule  string `yaml:"diff_schedule" json:"diff_schedule"`
	// IncrSchedule is optional (hourly incremental backups, plan §8 step 7).
	IncrSchedule string `yaml:"incr_schedule,omitempty" json:"incr_schedule,omitempty"`
	// RestoreTestSchedule runs the automatic restore test on the repository host; "off" disables it.
	RestoreTestSchedule string `yaml:"restore_test_schedule" json:"restore_test_schedule"`
	// RestoreTestMode is auto (default), full or sample: how much of the backup
	// the restore test restores. auto restores all of it up to 1 TiB when the
	// repository host has the room, and a sample otherwise.
	RestoreTestMode string `yaml:"restore_test_mode,omitempty" json:"restore_test_mode,omitempty"`
	BackupStandby   bool   `yaml:"backup_standby" json:"backup_standby"`
	CompressType    string `yaml:"compress_type" json:"compress_type"`
	CompressLevel   int    `yaml:"compress_level" json:"compress_level"`
	RepoPath        string `yaml:"repo_path" json:"repo_path"`
	CipherRequired  bool   `yaml:"cipher" json:"cipher"`
	// WithoutRepository accepts a cluster that has no repository host: no
	// backups, no point-in-time restore, and a replica that falls behind
	// max_slot_wal_keep_size must be rebuilt.
	WithoutRepository bool `yaml:"without_repository,omitempty" json:"without_repository,omitempty"`
	// OwnInstance gives this cluster its own pgBackRest directory, container
	// and port on the repository host, so that a shared controller can hold
	// the repositories of several clusters. Set when the cluster is created.
	OwnInstance bool `yaml:"own_instance,omitempty" json:"own_instance,omitempty"`
	// Repo2 is the optional second repository (MinIO or external S3).
	Repo2 Repo2 `yaml:"repo2,omitempty" json:"repo2,omitzero"`
	// Logical are the scheduled table and database backups.
	Logical []LogicalBackup `yaml:"logical,omitempty" json:"logical,omitempty"`
}

// Restore test modes (backup.restore_test_mode).
const (
	RestoreTestAuto   = "auto"
	RestoreTestFull   = "full"
	RestoreTestSample = "sample"
)

// ValidRestoreTestMode reports whether m is one of the modes.
func ValidRestoreTestMode(m string) bool {
	return m == RestoreTestAuto || m == RestoreTestFull || m == RestoreTestSample
}

// Images pins the container image references (by digest after bundle build).
type Images struct {
	Registry   string `yaml:"registry" json:"registry"`
	Postgres   string `yaml:"postgres" json:"postgres"`
	Etcd       string `yaml:"etcd" json:"etcd"`
	HAProxy    string `yaml:"haproxy" json:"haproxy"`
	Keepalived string `yaml:"keepalived" json:"keepalived"`
	PgBouncer  string `yaml:"pgbouncer" json:"pgbouncer"`
	Agent      string `yaml:"agent" json:"agent"`
	// Exporters (plan §6.2: 9100/9187/9127), mirrored into the registry.
	NodeExporter      string `yaml:"node_exporter" json:"node_exporter"`
	PostgresExporter  string `yaml:"postgres_exporter" json:"postgres_exporter"`
	PgBouncerExporter string `yaml:"pgbouncer_exporter" json:"pgbouncer_exporter"`
	// Optional central logs (monitoring.loki): Loki on the controller and
	// the Alloy shipper on every server.
	Loki  string `yaml:"loki,omitempty" json:"loki,omitempty"`
	Alloy string `yaml:"alloy,omitempty" json:"alloy,omitempty"`
	// MinIO for backup.repo2.type minio.
	MinIO string `yaml:"minio,omitempty" json:"minio,omitempty"`
}

// Monitoring configures metrics and alert delivery (plan §8 step 9).
type Monitoring struct {
	ScrapeInterval string `yaml:"scrape_interval" json:"scrape_interval"`
	// WebhookURL receives every alert (Alertmanager webhook format).
	WebhookURL string `yaml:"webhook_url,omitempty" json:"webhook_url,omitempty"`
	// Email delivery through an internal SMTP relay.
	SMTPSmarthost string   `yaml:"smtp_smarthost,omitempty" json:"smtp_smarthost,omitempty"`
	SMTPFrom      string   `yaml:"smtp_from,omitempty" json:"smtp_from,omitempty"`
	EmailTo       []string `yaml:"email_to,omitempty" json:"email_to,omitempty"`
	// SMTPUsername logs in to the relay; the password is a stored secret.
	SMTPUsername string `yaml:"smtp_username,omitempty" json:"smtp_username,omitempty"`
	// SMTPTLS is none (default), verify (a certificate the controller
	// trusts) or skip-verify (encrypted, any certificate).
	SMTPTLS string `yaml:"smtp_tls,omitempty" json:"smtp_tls,omitempty"`
	// Telegram sends to a chat through a bot; the token is a stored secret.
	Telegram Telegram `yaml:"telegram,omitempty" json:"telegram,omitzero"`
	// Loki is the optional central log store (off by default).
	Loki LokiSettings `yaml:"loki,omitempty" json:"loki,omitzero"`
	// Alerts changes single alert rules by name.
	Alerts map[string]AlertOverride `yaml:"alerts,omitempty" json:"alerts,omitempty"`
}

// SendsEmail reports whether the e-mail settings are complete. Alertmanager
// refuses its whole configuration, for every cluster, over one half-set receiver.
func (m Monitoring) SendsEmail() bool {
	return len(m.EmailTo) > 0 && m.SMTPSmarthost != "" && m.SMTPFrom != ""
}

// Cluster is the full desired state of one PgFort-managed cluster.
type Cluster struct {
	Name             string            `yaml:"name" json:"name"`
	Profile          Profile           `yaml:"profile" json:"profile"`
	PGMajor          int               `yaml:"pg_major" json:"pg_major"`
	Timezone         string            `yaml:"timezone" json:"timezone"`
	TimescaleLicense string            `yaml:"timescaledb_license" json:"timescaledb_license"` // timescale | apache
	WALLevel         string            `yaml:"wal_level" json:"wal_level"`
	Servers          []Server          `yaml:"servers" json:"servers"`
	Network          Network           `yaml:"network" json:"network"`
	Replication      Replication       `yaml:"replication" json:"replication"`
	Backup           Backup            `yaml:"backup" json:"backup"`
	Images           Images            `yaml:"images" json:"images"`
	Monitoring       Monitoring        `yaml:"monitoring" json:"monitoring"`
	Maintenance      Maintenance       `yaml:"maintenance,omitempty" json:"maintenance,omitempty"`
	Patroni          PatroniSettings   `yaml:"patroni" json:"patroni"`
	PgBouncer        PgBouncerSettings `yaml:"pgbouncer" json:"pgbouncer"`
	HAProxy          HAProxySettings   `yaml:"haproxy" json:"haproxy"`
	Etcd             EtcdSettings      `yaml:"etcd" json:"etcd"`
	Parameters       map[string]string `yaml:"parameters,omitempty" json:"parameters,omitempty"`
	ExtraHBA         []string          `yaml:"extra_hba,omitempty" json:"extra_hba,omitempty"`
	// ExtraIdent are pg_ident.conf lines for the rules of extra_hba with map=.
	ExtraIdent []string `yaml:"extra_ident,omitempty" json:"extra_ident,omitempty"`
	// DBRoleSettings are per-database and per-role settings (plan §8b.5),
	// applied with ALTER DATABASE/ROLE ... SET on the primary.
	DBRoleSettings []DBRoleSetting `yaml:"db_role_settings,omitempty" json:"db_role_settings,omitempty"`
	// Users and Databases are the application roles and databases. PgFort
	// creates them and keeps their attributes; removing one from the list
	// does not drop it (dropping is a separate, confirmed operation).
	Users     []User     `yaml:"users,omitempty" json:"users,omitempty"`
	Databases []Database `yaml:"databases,omitempty" json:"databases,omitempty"`
	// Chaos marks a non-production cluster and holds the SLA a failover
	// drill is compared with (chaos.go).
	Chaos Chaos `yaml:"chaos,omitempty" json:"chaos,omitempty"`
	// DR is the standby cluster / DR site configuration (plan §11.24).
	DR DR `yaml:"dr,omitempty" json:"dr,omitzero"`
	// Entry is the optional shared address for databases of several clusters (entry.go).
	Entry Entry `yaml:"entry,omitempty" json:"entry,omitzero"`
	// ServersInUse says that the servers already run other programs, for
	// example the database that is about to move here (inuse.go).
	ServersInUse bool `yaml:"servers_in_use,omitempty" json:"servers_in_use,omitempty"`
}

// User is an application role. A login role gets a generated password,
// kept encrypted by the controller (secret user_<name>).
type User struct {
	Name            string   `yaml:"name" json:"name"`
	NoLogin         bool     `yaml:"nologin,omitempty" json:"nologin,omitempty"` // a group role
	ConnectionLimit int      `yaml:"connection_limit,omitempty" json:"connection_limit,omitempty"`
	CreateDB        bool     `yaml:"createdb,omitempty" json:"createdb,omitempty"`
	CreateRole      bool     `yaml:"createrole,omitempty" json:"createrole,omitempty"`
	MemberOf        []string `yaml:"member_of,omitempty" json:"member_of,omitempty"`
}

// Database is an application database with the extensions it needs.
type Database struct {
	Name            string   `yaml:"name" json:"name"`
	Owner           string   `yaml:"owner,omitempty" json:"owner,omitempty"`
	ConnectionLimit int      `yaml:"connection_limit,omitempty" json:"connection_limit,omitempty"`
	Extensions      []string `yaml:"extensions,omitempty" json:"extensions,omitempty"`
}

// PatroniSettings are the DCS timing and failover settings (plan §8b.7,
// changed with PATCH /config) and the local log level.
type PatroniSettings struct {
	TTL                 int    `yaml:"ttl" json:"ttl"`
	LoopWait            int    `yaml:"loop_wait" json:"loop_wait"`
	RetryTimeout        int    `yaml:"retry_timeout" json:"retry_timeout"`
	PrimaryStartTimeout int    `yaml:"primary_start_timeout" json:"primary_start_timeout"`
	PrimaryStopTimeout  int    `yaml:"primary_stop_timeout" json:"primary_stop_timeout"`
	FailsafeMode        *bool  `yaml:"failsafe_mode,omitempty" json:"failsafe_mode,omitempty"`
	MemberSlotsTTL      string `yaml:"member_slots_ttl" json:"member_slots_ttl"`
	LogLevel            string `yaml:"log_level" json:"log_level"`
}

// Failsafe reports the effective failsafe_mode (default on).
func (p PatroniSettings) Failsafe() bool { return p.FailsafeMode == nil || *p.FailsafeMode }

// PgBouncerSettings are the pooler settings of plan §9.6.
type PgBouncerSettings struct {
	PoolMode              string        `yaml:"pool_mode" json:"pool_mode"`
	MaxClientConn         int           `yaml:"max_client_conn" json:"max_client_conn"`
	DefaultPoolSize       int           `yaml:"default_pool_size" json:"default_pool_size"`
	ReservePoolSize       int           `yaml:"reserve_pool_size" json:"reserve_pool_size"`
	MaxDBConnections      int           `yaml:"max_db_connections,omitempty" json:"max_db_connections,omitempty"`
	MaxPreparedStatements int           `yaml:"max_prepared_statements" json:"max_prepared_statements"`
	ServerLifetime        int           `yaml:"server_lifetime" json:"server_lifetime"`
	ServerIdleTimeout     int           `yaml:"server_idle_timeout" json:"server_idle_timeout"`
	QueryWaitTimeout      int           `yaml:"query_wait_timeout" json:"query_wait_timeout"`
	Databases             []PgBouncerDB `yaml:"databases,omitempty" json:"databases,omitempty"`
}

// PgBouncerDB overrides the pool of one database.
type PgBouncerDB struct {
	Name             string `yaml:"name" json:"name"`
	PoolSize         int    `yaml:"pool_size,omitempty" json:"pool_size,omitempty"`
	PoolMode         string `yaml:"pool_mode,omitempty" json:"pool_mode,omitempty"`
	MaxDBConnections int    `yaml:"max_db_connections,omitempty" json:"max_db_connections,omitempty"`
}

// HAProxySettings are the load balancer limits and timeouts (plan §9.4).
type HAProxySettings struct {
	MaxConn         int      `yaml:"maxconn" json:"maxconn"`
	ListenMaxConn   int      `yaml:"listen_maxconn" json:"listen_maxconn"`
	TimeoutConnect  string   `yaml:"timeout_connect" json:"timeout_connect"`
	TimeoutClient   string   `yaml:"timeout_client" json:"timeout_client"`
	TimeoutServer   string   `yaml:"timeout_server" json:"timeout_server"`
	TimeoutCheck    string   `yaml:"timeout_check" json:"timeout_check"`
	CheckInterval   string   `yaml:"check_interval" json:"check_interval"`
	AllowedNetworks []string `yaml:"allowed_networks,omitempty" json:"allowed_networks,omitempty"`
}

// EtcdSettings are the DCS member settings (plan §9.7).
type EtcdSettings struct {
	HeartbeatInterval       int    `yaml:"heartbeat_interval" json:"heartbeat_interval"` // ms
	ElectionTimeout         int    `yaml:"election_timeout" json:"election_timeout"`     // ms
	QuotaBackendBytes       int64  `yaml:"quota_backend_bytes" json:"quota_backend_bytes"`
	AutoCompactionRetention string `yaml:"auto_compaction_retention" json:"auto_compaction_retention"`
	SnapshotCount           int    `yaml:"snapshot_count" json:"snapshot_count"`
	LogLevel                string `yaml:"log_level" json:"log_level"`
}

// Maintenance holds the windows in which scheduled operations (a rolling
// restart for a parameter change, ...) may run, in the cluster time zone.
type Maintenance struct {
	Windows []string `yaml:"windows,omitempty" json:"windows,omitempty"` // "sun 02:00-04:00", "mon-fri 23:30-01:00"
}

// DefaultMaintenanceWindow is the window the first setup proposes: a weekly
// night that misses the Sunday full backup and the Wednesday restore test.
const DefaultMaintenanceWindow = "sat 03:00-05:00"

// DBRoleSetting is one scope of pg_db_role_setting: a database, a role, or a
// role in a database.
type DBRoleSetting struct {
	Database   string            `yaml:"database,omitempty" json:"database,omitempty"`
	Role       string            `yaml:"role,omitempty" json:"role,omitempty"`
	Parameters map[string]string `yaml:"parameters" json:"parameters"`
}

// Scope names the setting's target, for messages and keys.
func (d DBRoleSetting) Scope() string {
	switch {
	case d.Role != "" && d.Database != "":
		return "role " + d.Role + " in database " + d.Database
	case d.Role != "":
		return "role " + d.Role
	default:
		return "database " + d.Database
	}
}

// Load reads a cluster spec from YAML and applies defaults.
func Load(path string) (*Cluster, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Cluster
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("spec: %w", err)
	}
	c.ApplyDefaults()
	return &c, nil
}

// ApplyDefaults fills zero values with the plan's defaults.
func (c *Cluster) ApplyDefaults() {
	if c.Profile == "" {
		c.Profile = ProfileStandard
	}
	if c.PGMajor == 0 {
		c.PGMajor = 18
	}
	if c.Timezone == "" {
		c.Timezone = "UTC"
	}
	if c.TimescaleLicense == "" {
		c.TimescaleLicense = "timescale"
	}
	if c.WALLevel == "" {
		c.WALLevel = "replica"
	}
	c.Network.Ports.defaults()
	if c.Network.VIPPrefix == 0 {
		c.Network.VIPPrefix = 24
	}
	if c.Network.VRID == 0 {
		c.Network.VRID = 57
	}
	r := &c.Replication
	if r.SynchronousMode == "" {
		// With two or more replicas any one of them may confirm a commit, so
		// losing a replica does not stop writes.
		r.SynchronousMode = "on"
		if len(c.With(RoleDB)) >= 3 {
			r.SynchronousMode = "quorum"
		}
	}
	if r.SynchronousNodes == 0 {
		r.SynchronousNodes = 1
	}
	if r.MaxLagOnFailover == 0 {
		r.MaxLagOnFailover = 1048576
	}
	if r.ROMaxLag == "" {
		r.ROMaxLag = "64MB"
	}
	if r.Watchdog == "" {
		r.Watchdog = "required"
	}
	b := &c.Backup
	if b.Stanza == "" {
		b.Stanza = "pgf-" + c.Name
	}
	if b.RetentionFull == 0 {
		b.RetentionFull = 2
	}
	if b.RetentionDiff == 0 {
		b.RetentionDiff = 7
	}
	if b.ProcessMax == 0 {
		b.ProcessMax = 4
	}
	if b.PushQueueMax == "" {
		b.PushQueueMax = "20GiB"
	}
	if b.FullSchedule == "" {
		b.FullSchedule = "0 1 * * 0"
	}
	if b.DiffSchedule == "" {
		b.DiffSchedule = "0 1 * * 1-6"
	}
	if b.RepoPath == "" {
		b.RepoPath = "/var/lib/pgbackrest/repo"
	}
	if b.RestoreTestSchedule == "" {
		b.RestoreTestSchedule = "0 4 * * 3"
	}
	im := &c.Images
	if im.Registry == "" {
		im.Registry = "registry.pgfort.local:5000"
	}
	if im.Postgres == "" {
		im.Postgres = "pgfort/postgres:18"
	}
	if im.Etcd == "" {
		im.Etcd = "pgfort/etcd:3.6"
	}
	if im.HAProxy == "" {
		im.HAProxy = "pgfort/haproxy:3.2"
	}
	if im.Keepalived == "" {
		im.Keepalived = "pgfort/keepalived:2.3"
	}
	if im.PgBouncer == "" {
		im.PgBouncer = "pgfort/pgbouncer:1.26"
	}
	if im.Agent == "" {
		im.Agent = "pgfort/pgfort-agent:" + version.Version
	}
	if im.NodeExporter == "" {
		im.NodeExporter = "pgfort/node-exporter:v1.13.1"
	}
	if im.PostgresExporter == "" {
		im.PostgresExporter = "pgfort/postgres-exporter:v0.21.1"
	}
	if im.PgBouncerExporter == "" {
		im.PgBouncerExporter = "pgfort/pgbouncer-exporter:v0.12.1"
	}
	if c.Monitoring.ScrapeInterval == "" {
		c.Monitoring.ScrapeInterval = "15s"
	}
	c.lokiDefaults()
	c.repo2Defaults()
	c.drDefaults()
	if b.CompressType == "" {
		b.CompressType = "zst"
	}
	if b.CompressLevel == 0 {
		b.CompressLevel = 3
	}
	pt := &c.Patroni
	setInt(&pt.TTL, 30)
	setInt(&pt.LoopWait, 10)
	setInt(&pt.RetryTimeout, 10)
	setInt(&pt.PrimaryStartTimeout, 300)
	setInt(&pt.PrimaryStopTimeout, 60)
	setStr(&pt.MemberSlotsTTL, DefaultMemberSlotsTTL)
	setStr(&pt.LogLevel, "INFO")
	pb := &c.PgBouncer
	setStr(&pb.PoolMode, "transaction")
	setInt(&pb.MaxClientConn, 5000)
	setInt(&pb.DefaultPoolSize, 40)
	setInt(&pb.ReservePoolSize, 10)
	setInt(&pb.MaxPreparedStatements, 200)
	setInt(&pb.ServerLifetime, 3600)
	setInt(&pb.ServerIdleTimeout, 300)
	setInt(&pb.QueryWaitTimeout, 60)
	h := &c.HAProxy
	setInt(&h.MaxConn, 20000)
	setInt(&h.ListenMaxConn, 10000)
	setStr(&h.TimeoutConnect, "4s")
	setStr(&h.TimeoutClient, "30m")
	setStr(&h.TimeoutServer, "30m")
	setStr(&h.TimeoutCheck, "5s")
	setStr(&h.CheckInterval, "2s")
	e := &c.Etcd
	setInt(&e.HeartbeatInterval, 100)
	setInt(&e.ElectionTimeout, 1000)
	if e.QuotaBackendBytes == 0 {
		e.QuotaBackendBytes = 2 << 30
	}
	setStr(&e.AutoCompactionRetention, "1h")
	setInt(&e.SnapshotCount, 10000)
	setStr(&e.LogLevel, "info")
	c.Entry.defaults(c)
	c.readServerDefaults()
}

func setInt(p *int, v int) {
	if *p == 0 {
		*p = v
	}
}

func setStr(p *string, v string) {
	if *p == "" {
		*p = v
	}
}

// Scope is the Patroni scope / cluster_name.
func (c *Cluster) Scope() string { return "pgf-" + c.Name }

// With returns servers that have role r, sorted by name for stable output.
func (c *Cluster) With(r Role) []Server {
	var out []Server
	for _, s := range c.Servers {
		if s.Has(r) {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Server returns the server named name.
func (c *Cluster) Server(name string) (Server, bool) {
	for _, s := range c.Servers {
		if s.Name == name {
			return s, true
		}
	}
	return Server{}, false
}

// Severity of a validation finding.
type Severity string

const (
	Blocker Severity = "blocker"
	Warning Severity = "warning"
	Info    Severity = "info"
)

// Finding is one result of Validate.
type Finding struct {
	Severity Severity `json:"severity"`
	Rule     string   `json:"rule"`
	Message  string   `json:"message"`
}

func (f Finding) String() string { return fmt.Sprintf("[%s] %s: %s", f.Severity, f.Rule, f.Message) }

// Blocked reports whether any finding is a blocker.
func Blocked(fs []Finding) bool {
	for _, f := range fs {
		if f.Severity == Blocker {
			return true
		}
	}
	return false
}

// lbsApart returns two load balancers whose addresses are not in one network of
// this size.
func lbsApart(lb []Server, bits int) (a, b Server, apart bool) {
	for _, s := range lb[min(1, len(lb)):] {
		x, err1 := netip.ParseAddr(lb[0].IP)
		y, err2 := netip.ParseAddr(s.IP)
		if err1 != nil || err2 != nil {
			continue
		}
		if n, err := x.Prefix(bits); err == nil && !n.Contains(y) {
			return lb[0], s, true
		}
	}
	return a, b, false
}

// Validate applies the hard rules of plan §3.1 plus structural checks.
func (c *Cluster) Validate() []Finding {
	var fs []Finding
	add := func(sev Severity, rule, format string, a ...any) {
		fs = append(fs, Finding{sev, rule, fmt.Sprintf(format, a...)})
	}
	lab := c.Profile == ProfileLab

	im := c.Images
	for _, ref := range []string{im.Postgres, im.Etcd, im.HAProxy, im.Keepalived, im.PgBouncer, im.Agent,
		im.NodeExporter, im.PostgresExporter, im.PgBouncerExporter, im.Loki, im.Alloy, im.MinIO} {
		if strings.Contains("/"+im.Registry+"/"+ref, "/unverified/") {
			add(Blocker, "images.unverified", "%s is an unsigned upload; an admin must trust it in the registry first", ref)
		}
	}

	if c.Name == "" {
		add(Blocker, "name", "cluster name is required")
	}
	c.checkTexts(add)
	switch c.Profile {
	case ProfileLab, ProfileMinimalWitness, ProfileMinimalHA, ProfileStandard, ProfileProduction:
	default:
		add(Blocker, "profile", "unknown profile %q", c.Profile)
	}

	// Unique names / IPs.
	names, ips := map[string]bool{}, map[string]bool{}
	for _, s := range c.Servers {
		if s.Name == "" {
			add(Blocker, "server.name", "every server needs a name")
		} else if names[s.Name] {
			add(Blocker, "server.name", "duplicate server name %q", s.Name)
		}
		names[s.Name] = true
		if _, err := netip.ParseAddr(s.IP); err != nil {
			add(Blocker, "server.ip", "server %q: invalid ip %q", s.Name, s.IP)
		} else if ips[s.IP] {
			add(Blocker, "server.ip", "duplicate ip %s", s.IP)
		}
		ips[s.IP] = true
		if len(s.Roles) == 0 {
			add(Blocker, "server.roles", "server %q has no roles", s.Name)
		}
		switch s.Firewall {
		case "", FirewallNftables, FirewallFirewalld, FirewallNone:
		default:
			add(Blocker, "server.firewall", "server %q: firewall must be %q, %q or %q, got %q", s.Name, FirewallNftables, FirewallFirewalld, FirewallNone, s.Firewall)
		}
	}

	switch c.Network.Firewall {
	case "", FirewallNftables, FirewallFirewalld:
	case FirewallNone:
		add(Warning, "network.firewall", "PgFort leaves the firewall of the servers alone: limit who reaches the ports of the cluster with your own firewall")
	default:
		add(Blocker, "network.firewall", "network.firewall must be %q, %q or %q, got %q", FirewallNftables, FirewallFirewalld, FirewallNone, c.Network.Firewall)
	}
	c.validatePorts(add)
	c.validateInUse(add)

	if c.Backup.OwnInstance && !instanceNameRE.MatchString(c.Name) {
		add(Blocker, "backup.own_instance", "a cluster with its own backup instance needs a name of lower-case letters, digits, - and _; %q is used for its directory and container", c.Name)
	}

	db, etcd, lb := c.With(RoleDB), c.With(RoleEtcd), c.With(RoleLB)
	ctrl, repo := c.With(RoleController), c.With(RoleRepo)

	// etcd membership: odd, 3 or 5 (1 only in Lab).
	switch n := len(etcd); {
	case n == 1 && lab:
		add(Warning, "etcd.count", "single etcd member: no fault tolerance (Lab only)")
	case n == 3 || n == 5:
	default:
		add(Blocker, "etcd.count", "etcd must have 3 or 5 members (1 only in Lab); got %d", n)
	}

	// PostgreSQL nodes.
	switch n := len(db); {
	case n == 0:
		add(Blocker, "db.count", "at least one PostgreSQL node is required")
	case n == 1 && !lab:
		add(Blocker, "db.count", "at least 2 PostgreSQL nodes are required outside Lab")
	case n == 2:
		witness := false
		for _, e := range etcd {
			if !e.Has(RoleDB) {
				witness = true
			}
		}
		if !witness {
			add(Blocker, "db.witness", "with 2 PostgreSQL nodes an etcd witness on a third server is required")
		}
	}
	if len(db) == 2 && c.Replication.SynchronousMode != "off" {
		if c.Replication.SynchronousStrict {
			add(Blocker, "sync.nodes", "strict synchronous mode with 2 PostgreSQL nodes stops writes when the replica is down; use 3 nodes")
		} else {
			add(Warning, "sync.nodes", "synchronous mode with 2 PostgreSQL nodes degrades to async when the replica is down")
		}
	}
	if c.Replication.SynchronousNodes >= len(db) && len(db) > 0 && c.Replication.SynchronousMode != "off" {
		add(Blocker, "sync.count", "synchronous_node_count (%d) must be lower than the number of PostgreSQL nodes (%d)", c.Replication.SynchronousNodes, len(db))
	}
	switch c.Replication.SynchronousMode {
	case "on", "off", "quorum":
	default:
		add(Blocker, "sync.mode", "synchronous_mode must be on, off or quorum")
	}

	// Load balancers and VIP.
	if !lab {
		if len(lb) < 2 {
			add(Blocker, "lb.count", "a VIP needs at least 2 HAProxy+keepalived servers; got %d", len(lb))
		}
		vip, err := netip.ParseAddr(c.Network.VIP)
		if err != nil {
			add(Blocker, "network.vip", "invalid VIP %q", c.Network.VIP)
		} else if ips[vip.String()] {
			add(Blocker, "network.vip", "VIP %s equals a server address", vip)
		}
		if a, b, apart := lbsApart(lb, c.Network.VIPPrefix); apart {
			add(Warning, "network.vip", "load balancers %q (%s) and %q (%s) are not in one /%d network: the VIP %s can move between them only when both are in the same local network, not from one datacenter to another",
				a.Name, a.IP, b.Name, b.IP, c.Network.VIPPrefix, c.Network.VIP)
		}
		for _, s := range lb {
			if s.Interface == "" {
				add(Blocker, "lb.interface", "LB server %q needs the VIP interface name", s.Name)
			}
		}
		if c.Network.VRID < 1 || c.Network.VRID > 255 {
			add(Blocker, "network.vrid", "VRID must be between 1 and 255")
		}
	}
	for _, list := range [][]string{c.Network.ClientNets, c.Network.AdminNets, c.Network.RegistryConsumerNets} {
		for _, n := range list {
			p, err := netip.ParsePrefix(n)
			if err != nil {
				add(Blocker, "network.cidr", "invalid CIDR %q", n)
			} else if p.Bits() == 0 {
				add(Blocker, "network.cidr", "%s opens the service to everyone; 0.0.0.0/0 is not allowed", n)
			}
		}
	}
	for _, ip := range c.Network.StandbyControllers {
		a, err := netip.ParseAddr(ip)
		switch {
		case err != nil || !a.Is4():
			add(Blocker, "network.standby_controllers", "invalid IPv4 address %q", ip)
		case ips[a.String()]:
			add(Blocker, "network.standby_controllers", "%s is a server of this cluster; a standby controller is a separate host", ip)
		}
	}
	if len(c.Network.ClientNets) == 0 && !lab {
		add(Blocker, "network.client_nets", "at least one client CIDR is required")
	}
	if c.Network.ClusterCIDR != "" {
		p, err := netip.ParsePrefix(c.Network.ClusterCIDR)
		if err != nil {
			add(Blocker, "network.cluster_cidr", "invalid cluster CIDR %q", c.Network.ClusterCIDR)
		} else if p.Bits() == 0 {
			add(Blocker, "network.cluster_cidr", "%s opens the databases to everyone; give the network of the servers", p)
		}
		out := c.OutsideServers()
		if len(out) > 0 && len(out) == len(c.Servers) {
			add(Warning, "network.cluster_cidr", "no server is in the cluster network %s; is it the right one?", c.Network.ClusterCIDR)
			out = nil
		}
		for _, s := range out {
			add(Info, "network.cluster_cidr", "server %q (%s) is outside the cluster network %s; it gets access rules of its own", s.Name, s.IP, c.Network.ClusterCIDR)
		}
	} else {
		add(Blocker, "network.cluster_cidr", "cluster_cidr is required (used for pg_hba and firewall)")
	}

	// Controller and repo placement.
	if len(ctrl) != 1 {
		add(Blocker, "controller.count", "exactly one controller server is required; got %d", len(ctrl))
	}
	for _, s := range ctrl {
		if s.Has(RoleDB) {
			if lab {
				add(Warning, "controller.colocated", "controller on a database node (allowed in Lab only)")
			} else {
				add(Blocker, "controller.colocated", "controller %q must not run on a database node outside Lab", s.Name)
			}
		}
		if s.Has(RoleEtcd) {
			add(Warning, "controller.quorum", "controller %q is an etcd member: it shares the DCS quorum", s.Name)
		}
	}
	for _, sch := range [][2]string{{"full_schedule", c.Backup.FullSchedule}, {"diff_schedule", c.Backup.DiffSchedule},
		{"incr_schedule", c.Backup.IncrSchedule}, {"restore_test_schedule", c.Backup.RestoreTestSchedule}} {
		name, expr := sch[0], sch[1]
		if expr == "" || expr == "off" {
			continue
		}
		if _, err := cron.Parse(expr); err != nil {
			add(Blocker, "backup."+name, "%v", err)
		}
	}
	if m := c.Backup.RestoreTestMode; m != "" && !ValidRestoreTestMode(m) {
		add(Blocker, "backup.restore_test_mode", "restore_test_mode must be auto, full or sample, not %q", m)
	}
	switch {
	case len(repo) == 0 && c.Backup.WithoutRepository:
		add(Warning, "repo.count", "no backup repository: there are no backups and no point-in-time restore, and a replica that falls behind the WAL limit must be rebuilt from the primary")
	case len(repo) == 0 && !lab:
		add(Blocker, "repo.count", "a pgBackRest repository host is required (or set backup.without_repository to run without backups)")
	case len(repo) > 0 && c.Backup.WithoutRepository:
		add(Blocker, "repo.count", "backup.without_repository is set but %q has the repo role", repo[0].Name)
	}
	for _, s := range repo {
		if s.Has(RoleDB) && !lab {
			add(Blocker, "repo.colocated", "backup repository %q must not live on a database node", s.Name)
		}
	}

	// LB colocated with DB: VIP traffic and postgres share the host (§6.2).
	for _, s := range lb {
		if s.Has(RoleDB) && c.Network.Ports.RW == c.Network.Ports.Postgres && c.Network.VIP == s.IP {
			add(Blocker, "ports.conflict", "on %q HAProxy and postgres would bind the same address:port", s.Name)
		}
	}

	// Heterogeneous RAM (>25%) among promotable nodes (§8b.6).
	minR, maxR := 0, 0
	for _, s := range db {
		if s.RAMMB == 0 {
			continue
		}
		if minR == 0 || s.RAMMB < minR {
			minR = s.RAMMB
		}
		if s.RAMMB > maxR {
			maxR = s.RAMMB
		}
	}
	if minR > 0 && float64(maxR-minR)/float64(minR) > 0.25 {
		add(Warning, "db.ram", "database nodes differ in RAM by more than 25%% (%d MB vs %d MB)", minR, maxR)
	}

	if c.PGMajor < 17 {
		add(Blocker, "pg.major", "PgFort v1 supports PostgreSQL 18 only (compat.yaml)")
	}
	switch c.TimescaleLicense {
	case "timescale", "apache":
	default:
		add(Blocker, "timescaledb.license", "timescaledb_license must be timescale or apache")
	}
	switch c.Replication.Watchdog {
	case "off", "automatic", "required":
	default:
		add(Blocker, "watchdog", "watchdog must be off, automatic or required")
	}
	if c.Replication.Watchdog == "off" && !lab {
		add(Warning, "watchdog", "watchdog is off: split-brain protection relies on Patroni alone")
	}
	c.validateComponents(add)
	c.validateReplication(add)
	c.validateTuning(add)
	c.validateObjects(add)
	c.validateChaos(add)
	if _, err := window.ParseAll(c.Maintenance.Windows); err != nil {
		add(Blocker, "maintenance", "%v", err)
	}
	seenScope := map[string]bool{}
	for _, d := range c.DBRoleSettings {
		if d.Database == "" && d.Role == "" {
			add(Blocker, "db_role_settings", "a db_role_settings entry needs a database, a role or both")
			continue
		}
		if !validIdent(d.Database) || !validIdent(d.Role) {
			add(Blocker, "db_role_settings", "%s: names must be 1-63 characters without quotes or control characters", d.Scope())
		}
		if seenScope[d.Scope()] {
			add(Blocker, "db_role_settings", "%s is listed twice", d.Scope())
		}
		seenScope[d.Scope()] = true
		if len(d.Parameters) == 0 {
			add(Blocker, "db_role_settings", "%s has no parameters", d.Scope())
		}
		for k := range d.Parameters {
			if !gucName(k) {
				add(Blocker, "db_role_settings", "%s: invalid parameter name %q", d.Scope(), k)
			}
		}
	}
	fs = append(fs, c.validateReceivers()...)
	if m := c.Monitoring; len(m.EmailTo) > 0 && !m.SendsEmail() {
		fs = append(fs, Finding{Warning, "monitoring", "email_to needs smtp_smarthost and smtp_from; without them no alert e-mail is sent"})
	}
	if CheckAlerts != nil {
		fs = append(fs, CheckAlerts(c)...)
	}
	fs = append(fs, c.validateLoki()...)
	fs = append(fs, c.validateDR()...)
	fs = append(fs, c.validateLogical()...)
	fs = append(fs, c.validateEntry()...)
	fs = append(fs, c.validateReadServers()...)
	return append(fs, c.validateRepo2()...)
}

// validIdent accepts an empty name or a PostgreSQL identifier that can be
// safely double-quoted.
func validIdent(s string) bool {
	if len(s) > 63 {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == '"' {
			return false
		}
	}
	return true
}

func gucName(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r == '_':
		case (r >= '0' && r <= '9') || r == '.':
			if i == 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// MinRAMMB returns the RAM of the smallest promotable DB node (0 if unknown).
// Cluster-wide memory settings are sized for it, since any node may become primary.
func (c *Cluster) MinRAMMB() int {
	m := 0
	for _, s := range c.With(RoleDB) {
		if !s.Promotable() || s.RAMMB == 0 {
			continue
		}
		if r := s.OwnRAMMB(); m == 0 || r < m {
			m = r
		}
	}
	return m
}

// MinCPUs returns the CPU count of the smallest promotable DB node.
func (c *Cluster) MinCPUs() int {
	m := 0
	for _, s := range c.With(RoleDB) {
		if !s.Promotable() || s.CPUs == 0 {
			continue
		}
		if m == 0 || s.CPUs < m {
			m = s.CPUs
		}
	}
	return m
}
