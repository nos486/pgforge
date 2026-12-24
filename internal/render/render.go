// Package render turns a cluster desired state into the files under /app on
// every server (plan §4, §8b.7, §9). The controller renders; the agent writes
// the files, substituting secrets, and reports hashes for drift detection.
package render

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"time"

	"github.com/nos486/pgfort/internal/spec"
)

//go:embed templates/*
var templateFS embed.FS

// File is one rendered file destined for a server.
type File struct {
	Path    string      `json:"path"`
	Mode    fs.FileMode `json:"mode"`
	UID     int         `json:"uid"`
	GID     int         `json:"gid"`
	Content []byte      `json:"content"`
}

// SHA256 returns the hex digest of the rendered content (before secrets are filled in).
func (f File) SHA256() string { return Hash(f.Content) }

// Hash is the hex sha256 the agent reports for a file.
func Hash(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Fixed UIDs of plan §4.3.
const (
	UIDPostgres  = 999
	UIDEtcd      = 1001
	UIDPgBouncer = 1002
	UIDHAProxy   = 99
	// UIDNobody runs the exporters.
	UIDNobody          = 65534
	UIDVictoriaMetrics = 1004
	UIDAlertmanager    = 1005
)

// Secret returns the placeholder the agent replaces with a secret value.
func Secret(name string) string { return "{{ secret:" + name + " }}" }

var secretRE = regexp.MustCompile(`\{\{ secret:([a-z0-9_]+) \}\}`)

// SecretNames lists the secret placeholders used in content.
func SecretNames(content []byte) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range secretRE.FindAllSubmatch(content, -1) {
		n := string(m[1])
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// ResolveSecrets substitutes placeholders. Every placeholder must have a value.
func ResolveSecrets(content []byte, secrets map[string]string) ([]byte, error) {
	var missing []string
	out := secretRE.ReplaceAllFunc(content, func(m []byte) []byte {
		name := string(secretRE.FindSubmatch(m)[1])
		v, ok := secrets[name]
		if !ok {
			missing = append(missing, name)
			return m
		}
		return []byte(v)
	})
	if len(missing) > 0 {
		return nil, fmt.Errorf("render: missing secrets: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

type data struct {
	C        *spec.Cluster
	S        spec.Server
	P        spec.Ports
	DB       []spec.Server
	Etcd     []spec.Server
	LB       []spec.Server
	Peers    []spec.Server
	Repo     spec.Server
	MinIO    spec.Server
	Ctrl     spec.Server
	Priority int
	// Others are the servers of the other clusters of this controller, set
	// for the controller server only.
	Others []string
	// Sharing are all clusters of this controller, C included, by name. It
	// is C alone on the other servers and when a cluster is rendered alone.
	Sharing []*spec.Cluster
	// Guests are the roles other than controller that the clusters in Others
	// have on this server; its firewall and monitor job cover them too.
	Guests []data
}

// ShmSize is /dev/shm of the PostgreSQL container as compose writes it.
func (d data) ShmSize() string {
	if n := d.S.Shm(); n%1024 != 0 {
		return strconv.Itoa(n) + "mb"
	}
	return strconv.Itoa(d.S.Shm()/1024) + "gb"
}

// SameController returns the other clusters that name the same controller
// server as c. The controller host has one firewall for all of them, so the
// controller sets this at start; without it a cluster is rendered alone.
var SameController func(c *spec.Cluster) ([]*spec.Cluster, error)

// addOthers opens the controller server for the clusters it also serves.
func (d *data) addOthers() error {
	d.Sharing = []*spec.Cluster{d.C}
	if SameController == nil || !d.S.Has(spec.RoleController) {
		return nil
	}
	others, err := SameController(d.C)
	if err != nil {
		return err
	}
	c := *d.C
	merge := func(l *[]string, add []string) {
		out := slices.Clone(*l)
		for _, a := range add {
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
		*l = out
	}
	for _, o := range others {
		d.Sharing = append(d.Sharing, o)
		for _, s := range o.Servers {
			if s.IP != d.S.IP {
				merge(&d.Others, []string{s.IP})
				continue
			}
			s.Roles = slices.DeleteFunc(slices.Clone(s.Roles), func(r spec.Role) bool { return r == spec.RoleController })
			if len(s.Roles) > 0 {
				g, err := newData(o, s)
				if err != nil {
					return err
				}
				d.Guests = append(d.Guests, g)
			}
		}
		merge(&c.Network.AdminNets, o.Network.AdminNets)
		merge(&c.Network.RegistryConsumerNets, o.Network.RegistryConsumerNets)
		merge(&c.Network.StandbyControllers, o.Network.StandbyControllers)
	}
	// By name, so that every cluster renders the same shared files.
	slices.SortFunc(d.Guests, func(a, b data) int { return strings.Compare(a.C.Name, b.C.Name) })
	slices.SortFunc(d.Sharing, func(a, b *spec.Cluster) int { return strings.Compare(a.Name, b.Name) })
	d.C = &c
	return nil
}

// Controllers are the addresses of the controller and of its standbys.
func (d data) Controllers() []string {
	var out []string
	if d.Ctrl.IP != "" {
		out = append(out, d.Ctrl.IP)
	}
	return append(out, d.C.Network.StandbyControllers...)
}

// SharedPort is a listener of another cluster on this server.
type SharedPort struct {
	Set, Match, From string
}

// SharedPorts are the nftables rules for the roles in Guests. The agent and
// node exporter ports are open to the controller already.
func (d data) SharedPorts() []SharedPort {
	var out []SharedPort
	for _, g := range d.Guests {
		for _, sv := range firewallServices(g) {
			if sv.proto == "tcp" && (sv.port == g.P.Agent || sv.port == g.P.NodeExporter) {
				continue
			}
			m := fmt.Sprintf("%s dport %d", sv.proto, sv.port)
			if sv.proto == "vrrp" {
				m = "ip protocol 112"
			}
			if sv.dest != "" {
				m = "ip daddr " + sv.dest + " " + m
			}
			out = append(out, SharedPort{Set: fmt.Sprintf("shared_%d", len(out)+1), Match: m, From: strings.Join(sv.from, ", ")})
		}
	}
	return out
}

// NodeSets lists the nftables sets that contain managed nodes.
func (d data) NodeSets() []string {
	out := []string{"cluster_nodes", "etcd_nodes"}
	if len(d.LB) > 0 {
		out = append(out, "lb_nodes")
	}
	if d.Repo.IP != "" {
		out = append(out, "repo_nodes")
	}
	if d.MinIO.IP != "" && d.MinIO.IP != d.Repo.IP {
		out = append(out, "minio_nodes")
	}
	if len(d.Others) > 0 {
		out = append(out, "other_nodes")
	}
	return out
}

// PgBouncer returns this server's pooler settings (its own limits included).
// CloneSources are the servers that could give this one a base backup.
func (d data) CloneSources() []string {
	var out []string
	if so := d.C.DR.StandbyOf; so != nil && so.Host != "" {
		out = append(out, hostPort(so.Host, so.Port))
	}
	for _, s := range d.C.With(spec.RoleDB) {
		if s.Name != d.S.Name {
			out = append(out, hostPort(s.IP, d.C.Network.Ports.Postgres))
		}
	}
	return out
}

func (d data) PgBouncer() spec.PgBouncerSettings { return d.C.PgBouncerFor(d.S) }

// ReadPool are the database servers that share the general reads.
func (d data) ReadPool() []spec.Server {
	return d.dbWhere(func(s spec.Server) bool { return s.ReadServer == nil })
}

// ReadServers are the database servers with a read port of their own.
func (d data) ReadServers() []spec.Server { return d.C.ReadServers() }

// RefusedUsers are the users this server's pooler refuses.
func (d data) RefusedUsers() []string { return d.C.RefusedUsers(d.S) }

// PoolerRules reports whether this server's pooler has access rules.
func (d data) PoolerRules() bool { return d.S.ReadServer != nil || len(d.RefusedUsers()) > 0 }

// EntryPoolPort is the port of the shared address' pooler.
func (d data) EntryPoolPort() int { return spec.EntryPoolPort }

// Image returns the full registry reference of an image.
func (d data) Image(ref string) string { return d.C.Images.Registry + "/" + ref }

// EtcdQuorum is the number of etcd members that make a majority.
func (d data) EtcdQuorum() int { return len(d.Etcd)/2 + 1 }

var funcs = template.FuncMap{
	"secret":      Secret,
	"entrySecret": spec.EntrySecret, "entryRole": spec.EntryRole, "entryAlias": spec.EntryAlias,
	// one wraps a cluster for templates that take a list.
	"one": func(c *spec.Cluster) []*spec.Cluster { return []*spec.Cluster{c} },
	"inc": func(i int) int { return i + 1 },
	"monitoringPorts": func() map[string]int {
		return map[string]int{"victoriametrics": 8428, "vmalert": 8880, "alertmanager": 9093}
	},
	"dec":  func(i int) int { return i - 1 },
	"join": func(s []string) string { return strings.Join(s, ", ") },
	// quoted is a list of names in a rule of the pooler; without names, all.
	"quoted": func(s []string) string {
		if len(s) == 0 {
			return "all"
		}
		return `"` + strings.Join(s, `","`) + `"`
	},
	"joinsp": func(s []string) string { return strings.Join(s, " ") },
	// names is a regular expression that matches the servers' names.
	"names": func(ss []spec.Server) string {
		var out []string
		for _, s := range ss {
			out = append(out, regexp.QuoteMeta(s.Name))
		}
		return strings.Join(out, "|")
	},
	// slots are the replication slot names Patroni gives these members.
	"secs": func(d time.Duration) int64 { return int64(d.Seconds()) },
	"slots": func(ss []spec.Server) string {
		var out []string
		for _, s := range ss {
			out = append(out, regexp.QuoteMeta(strings.NewReplacer("-", "_", ".", "_").Replace(strings.ToLower(s.Name))))
		}
		return strings.Join(out, "|")
	},
	"ips": func(ss []spec.Server) string {
		var out []string
		for _, s := range ss {
			out = append(out, s.IP)
		}
		return strings.Join(out, ", ")
	},
}

var tmpl = template.Must(template.New("").Funcs(funcs).Option("missingkey=error").ParseFS(templateFS, "templates/*"))

func execute(name string, d data) ([]byte, error) {
	var buf bytes.Buffer
	t := tmpl.Lookup(name)
	if t == nil {
		return nil, fmt.Errorf("render: no template %s", name)
	}
	if err := t.Execute(&buf, d); err != nil {
		return nil, fmt.Errorf("render %s: %w", name, err)
	}
	return buf.Bytes(), nil
}

// Cluster renders the files of every server, keyed by server name.
func Cluster(c *spec.Cluster) (map[string][]File, error) {
	out := map[string][]File{}
	for _, s := range c.Servers {
		files, err := Server(c, s)
		if err != nil {
			return nil, err
		}
		out[s.Name] = files
	}
	return out, nil
}

func newData(c *spec.Cluster, s spec.Server) (data, error) {
	d := data{C: c, S: s, P: c.Network.Ports, DB: c.With(spec.RoleDB), Etcd: c.With(spec.RoleEtcd), LB: c.With(spec.RoleLB)}
	if r := c.With(spec.RoleRepo); len(r) > 0 {
		d.Repo = r[0]
	}
	if r := c.With(spec.RoleController); len(r) > 0 {
		d.Ctrl = r[0]
	}
	if r := c.With(spec.RoleMinIO); len(r) > 0 {
		d.MinIO = r[0]
	}
	err := d.addOthers()
	return d, err
}

// controllerRules holds the alerts of the controller itself. Cluster names
// cannot start with an underscore, so no cluster's rules can replace it.
const controllerRules = "_controller.yml"

// Server renders all files for one server according to its roles.
func Server(c *spec.Cluster, s spec.Server) ([]File, error) {
	d, err := newData(c, s)
	if err != nil {
		return nil, err
	}
	var files []File
	add := func(path, tmplName string, mode fs.FileMode, uid int) error {
		b, err := execute(tmplName, d)
		if err != nil {
			return err
		}
		if tmplName == "vmalert-rules.yml.tmpl" {
			if b, err = overrideAlerts(b, c.Monitoring.Alerts); err != nil {
				return err
			}
		}
		files = append(files, File{Path: path, Mode: mode, UID: uid, GID: uid, Content: b})
		return nil
	}
	type item struct {
		path, tmpl string
		mode       fs.FileMode
		uid        int
	}
	var items []item

	if s.Has(spec.RoleDB) {
		pat, err := Patroni(c, s)
		if err != nil {
			return nil, err
		}
		files = append(files, File{Path: patroniFile, Mode: 0o600, UID: UIDPostgres, GID: UIDPostgres, Content: pat})
		items = append(items,
			item{"/app/postgres/docker-compose.yml", "postgres-compose.yml.tmpl", 0o640, 0},
			item{"/app/postgres/.env", "env.tmpl", 0o600, 0},
			item{"/app/postgres/config/callbacks/on_role_change.sh", "on_role_change.sh", 0o750, UIDPostgres},
			item{cloneScriptHost, "clone_replica.sh", 0o750, UIDPostgres},
			// Holds role passwords after secret substitution, so owner-only.
			item{"/app/postgres/config/callbacks/post_bootstrap.sh", "post_bootstrap.sh", 0o700, UIDPostgres},
			// Holds the S3 keys and cipher passphrase of repo2 when it is configured.
			item{"/app/pgbackrest/config/pgbackrest.conf", "pgbackrest-db.conf.tmpl", 0o600, UIDPostgres},
			item{"/app/pgbouncer/docker-compose.yml", "pgbouncer-compose.yml.tmpl", 0o640, 0},
			item{"/app/pgbouncer/.env", "env.tmpl", 0o600, 0},
			item{"/app/pgbouncer/config/pgbouncer.ini", "pgbouncer.ini.tmpl", 0o600, UIDPgBouncer},
			item{"/app/pgbouncer/config/userlist.txt", "userlist.txt.tmpl", 0o600, UIDPgBouncer},
		)
		if d.PoolerRules() {
			items = append(items, item{"/app/pgbouncer/config/pgbouncer_hba.conf", "pgbouncer_hba.conf.tmpl", 0o600, UIDPgBouncer})
		}
	}
	if s.Has(spec.RoleEtcd) {
		items = append(items,
			item{"/app/etcd/docker-compose.yml", "etcd-compose.yml.tmpl", 0o640, 0},
			item{"/app/etcd/.env", "env.tmpl", 0o600, 0},
			item{"/app/etcd/config/etcd.yml", "etcd.yml.tmpl", 0o600, UIDEtcd},
		)
	}
	if s.Has(spec.RoleLB) {
		for i, l := range d.LB {
			if l.Name == s.Name {
				d.Priority = 110 - 10*i
			} else {
				d.Peers = append(d.Peers, l)
			}
		}
		items = append(items,
			item{"/app/haproxy/docker-compose.yml", "haproxy-compose.yml.tmpl", 0o640, 0},
			item{"/app/haproxy/.env", "env.tmpl", 0o600, 0},
			item{"/app/haproxy/config/haproxy.cfg", "haproxy.cfg.tmpl", 0o640, UIDHAProxy},
			item{"/app/keepalived/docker-compose.yml", "keepalived-compose.yml.tmpl", 0o640, 0},
			item{"/app/keepalived/config/keepalived.conf", "keepalived.conf.tmpl", 0o600, 0},
			item{"/app/keepalived/config/check_haproxy.sh", "check_haproxy.sh", 0o700, 0},
		)
		if c.Entry.Enabled {
			dir := "/app/" + spec.EntryProject
			items = append(items,
				item{dir + "/docker-compose.yml", "entry-compose.yml.tmpl", 0o640, 0},
				item{dir + "/config/pgbouncer.ini", "entry.ini.tmpl", 0o600, UIDPgBouncer},
				item{dir + "/config/userlist.txt", "entry-userlist.txt.tmpl", 0o600, UIDPgBouncer},
			)
		}
	}
	if s.Has(spec.RoleRepo) {
		items = append(items,
			item{c.RepoDir() + "/docker-compose.yml", "pgbackrest-repo-compose.yml.tmpl", 0o640, 0},
			// Holds the repository cipher passphrase after secret substitution.
			item{c.RepoDir() + "/config/pgbackrest.conf", "pgbackrest-repo.conf.tmpl", 0o600, UIDPostgres},
			item{c.RepoDir() + "/config/restore-test.conf", "pgbackrest-restore-test.conf.tmpl", 0o600, UIDPostgres},
		)
		job, err := BackupJob(c)
		if err != nil {
			return nil, err
		}
		files = append(files, File{Path: BackupJobFile(c.RepoInstance()), Mode: 0o600, UID: 0, GID: 0, Content: job})
	}
	if s.Has(spec.RoleController) {
		items = append(items,
			item{"/app/victoriametrics/config/scrape.yml", "vm-scrape-main.yml", 0o640, UIDVictoriaMetrics},
			item{"/app/victoriametrics/config/scrape.d/" + c.Name + ".yml", "vm-scrape.yml.tmpl", 0o640, UIDVictoriaMetrics},
			item{"/app/vmalert/config/rules/" + c.Name + ".yml", "vmalert-rules.yml.tmpl", 0o640, UIDVictoriaMetrics},
			item{"/app/vmalert/config/rules/" + controllerRules, "vmalert-controller.yml.tmpl", 0o640, UIDVictoriaMetrics},
			item{"/app/alertmanager/config/alertmanager.yml", "alertmanager.yml.tmpl", 0o640, UIDAlertmanager},
		)
		// Files of their own, because alertmanager.yml is shared: applying one
		// cluster has no access to the secrets of another.
		for _, n := range c.Monitoring.ReceiverSecrets() {
			ext := map[string]string{spec.SecretSMTPPassword: "smtp-password", spec.SecretTelegramToken: "telegram-token"}[n]
			files = append(files, File{Path: "/app/alertmanager/config/" + c.Name + "." + ext, Mode: 0o600, UID: UIDAlertmanager, GID: UIDAlertmanager, Content: []byte(Secret(n))})
		}
	}
	items = append(items,
		item{"/app/exporters/docker-compose.yml", "exporters-compose.yml.tmpl", 0o640, 0},
		item{"/app/exporters/config/web.yml", "exporter-web.yml", 0o644, 0},
	)
	if s.Has(spec.RoleDB) {
		items = append(items, item{"/app/exporters/.env", "exporters-env.tmpl", 0o600, 0})
	}
	if c.FirewallOn(s) == spec.FirewallFirewalld {
		pol, err := firewalldPolicy(d)
		if err != nil {
			return nil, err
		}
		files = append(files, File{Path: FirewalldPath, Mode: 0o600, Content: pol})
	} else if c.FirewallOn(s) == spec.FirewallNftables {
		items = append(items, item{NftablesPath, "nftables.nft.tmpl", 0o600, 0})
	}
	items = append(items, item{"/app/pgfort-agent/docker-compose.yml", "agent-compose.yml.tmpl", 0o640, 0})

	for _, it := range items {
		if err := add(it.path, it.tmpl, it.mode, it.uid); err != nil {
			return nil, err
		}
	}
	jf, err := logicalJobs(c, s)
	if err != nil {
		return nil, err
	}
	files = append(files, jf...)
	rf, err := repo2Files(d)
	if err != nil {
		return nil, err
	}
	files = append(files, rf...)
	df, err := drFiles(d)
	if err != nil {
		return nil, err
	}
	files = append(files, df...)
	lf, err := lokiFiles(d)
	if err != nil {
		return nil, err
	}
	files = append(files, lf...)
	mj, err := monitorJob(d, files)
	if err != nil {
		return nil, err
	}
	wf, err := watchFiles(d)
	if err != nil {
		return nil, err
	}
	files = append(append(files, File{Path: MonitorJobPath, Mode: 0o600, Content: mj}), wf...)
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	return files, nil
}
