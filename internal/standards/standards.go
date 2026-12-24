// Package standards renders the host-level changes of the Standards step
// (plan §5.2): sysctl, THP, limits, kernel modules, the watchdog udev rule,
// journald, Docker daemon.json, chrony, logrotate, the managed /etc/hosts block,
// service users with fixed UIDs and the /app tree. They are applied once during
// bootstrap over SSH (these paths are outside the agent's /app allow-list) and
// re-checked later for drift.
package standards

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"sort"
	"strings"

	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// HugePageSize is the x86_64 default huge page size.
const HugePageSize = 2 << 20

// Host describes one server for rendering.
type Host struct {
	Server  spec.Server
	SwapMB  int  // from the Prerequisites Doctor
	RHEL    bool // rpm family: SELinux labels, tuned, dnf-automatic
	SELinux bool // enforcing: label /app, load the PgFort module, Docker selinux-enabled
	// CAPEM is the internal CA; when set, Docker trusts the local registry with it.
	CAPEM []byte
	// Docker is set when the host's Docker already holds images or containers
	// in another place than ours: its storage stays where it is.
	Docker *DockerStorage
}

// DockerStorage is where a Docker that is in use keeps its data. Moving it
// would hide every image and container of the host, the controller's own
// included when it was started with docker compose (docs/offline.md).
type DockerStorage struct {
	Root     string          // docker info: DockerRootDir
	Driver   string          // storage-driver of its daemon.json; empty: Docker's choice
	Features map[string]bool // features of its daemon.json (containerd-snapshotter)
}

// DockerProbe prints what ParseDockerStorage reads.
const DockerProbe = `docker info -f '{{.DockerRootDir}} {{.Driver}} {{.Containers}} {{.Images}}' 2>/dev/null || echo none
cat /etc/docker/daemon.json 2>/dev/null || true
`

// ParseDockerStorage returns the storage to keep, or nil when Docker is
// missing, empty, or already where the Standards step puts it.
func ParseDockerStorage(out string) *DockerStorage {
	line, file, _ := strings.Cut(out, "\n")
	f := strings.Fields(line)
	if len(f) != 4 || f[2] == "0" && f[3] == "0" || f[0] == dockerRoot && f[1] == dockerDriver {
		return nil
	}
	d := &DockerStorage{Root: f[0]}
	var conf struct {
		Driver   string          `json:"storage-driver"`
		Features map[string]bool `json:"features"`
	}
	_ = json.Unmarshal([]byte(file), &conf)
	d.Driver, d.Features = conf.Driver, conf.Features
	return d
}

const (
	dockerRoot   = "/app/docker/data"
	dockerDriver = "overlay2"
)

// Kernel holds computed kernel memory settings (shown in the Plan).
type Kernel struct {
	NrHugepages      int `json:"nr_hugepages"`
	OvercommitMemory int `json:"overcommit_memory"`
	OvercommitRatio  int `json:"overcommit_ratio"`
}

// minStrictRAMMB is an 8 GB server, less what its firmware and kernel keep.
const minStrictRAMMB = 7000

// ComputeKernel derives hugepages and overcommit from RAM, swap and
// shared_buffers. overcommit_memory=2 is only for dedicated DB nodes (§5.2)
// with at least minStrictRAMMB: on a smaller one the commit limit is below what
// the containers reserve, and PostgreSQL cannot map its shared memory.
func ComputeKernel(c *spec.Cluster, h Host, params map[string]string) Kernel {
	k := Kernel{OvercommitMemory: 0}
	if c.ServersInUse {
		return k // strict accounting or reserved pages would take memory from the other programs
	}
	s := h.Server
	dedicatedDB := s.Has(spec.RoleDB) && !s.Has(spec.RoleController) && !s.Has(spec.RoleLB) && !s.Has(spec.RoleRepo)
	if s.Has(spec.RoleDB) && params["huge_pages"] != "off" && (s.RAMMB >= 32*1024 || params["huge_pages"] == "on") {
		if sb, err := tune.ParseBytes(params["shared_buffers"], 8192); err == nil {
			// Next to the buffers PostgreSQL keeps about 100 MB for WAL
			// buffers, connections, locks and extensions, and 2-4% of the
			// buffers' size to manage them.
			k.NrHugepages = int(math.Ceil((float64(sb)*1.05 + 128<<20) / HugePageSize))
		}
	}
	if dedicatedDB && s.RAMMB >= minStrictRAMMB {
		k.OvercommitMemory = 2
		ram := float64(s.RAMMB)
		huge := float64(k.NrHugepages*HugePageSize) / (1 << 20)
		nonHuge := ram - huge
		// CommitLimit = swap + nonHuge × ratio: leave ~1GB (or 10%) of the
		// non-huge memory unreserved so fork() keeps working.
		reserve := math.Max(1024, 0.10*nonHuge)
		ratio := int(math.Round(100 * (nonHuge - reserve) / nonHuge))
		k.OvercommitRatio = min(95, max(50, ratio))
	}
	return k
}

// Files renders the host files of one server.
func Files(c *spec.Cluster, h Host) ([]render.File, Kernel, error) {
	params, err := render.ServerParameters(c, h.Server)
	if err != nil {
		return nil, Kernel{}, err
	}
	k := ComputeKernel(c, h, params)
	s := h.Server
	var out []render.File
	add := func(path string, mode fs.FileMode, content string) {
		out = append(out, render.File{Path: path, Mode: mode, Content: []byte(content)})
	}

	if c.ServersInUse {
		for _, f := range inUseFiles(c, h) {
			add(f.Path, f.Mode, string(f.Content))
		}
		return out, k, nil
	}

	// sysctl
	var b strings.Builder
	b.WriteString("# Rendered by PgFort (plan §5.2). Manual edits are reported as drift.\n")
	b.WriteString("# ---- memory ----\nvm.swappiness = 1\n")
	if k.OvercommitMemory == 2 {
		fmt.Fprintf(&b, "vm.overcommit_memory = 2\nvm.overcommit_ratio = %d\n", k.OvercommitRatio)
	} else if s.Has(spec.RoleDB) && s.RAMMB > 0 && s.RAMMB < minStrictRAMMB {
		b.WriteString("vm.overcommit_memory = 0\n") // resets a server that had 2
	}
	b.WriteString("vm.dirty_background_bytes = 67108864\nvm.dirty_bytes = 536870912\nvm.zone_reclaim_mode = 0\n")
	fmt.Fprintf(&b, "vm.nr_hugepages = %d\nvm.max_map_count = 262144\n", k.NrHugepages)
	b.WriteString("# ---- network ----\nnet.core.somaxconn = 4096\nnet.ipv4.tcp_max_syn_backlog = 8192\nnet.ipv4.ip_local_port_range = 10240 65000\n")
	b.WriteString("net.ipv4.tcp_keepalive_time = 60\nnet.ipv4.tcp_keepalive_intvl = 10\nnet.ipv4.tcp_keepalive_probes = 6\nnet.ipv4.tcp_retries2 = 8\n")
	if s.Has(spec.RoleLB) {
		b.WriteString("net.ipv4.ip_nonlocal_bind = 1\n")
	}
	b.WriteString("net.ipv4.conf.all.rp_filter = 1\n# ---- files / kernel ----\nfs.file-max = 2097152\nfs.aio-max-nr = 1048576\nkernel.panic = 10\nkernel.panic_on_oops = 1\n")
	add("/etc/sysctl.d/90-pgfort.conf", 0o644, b.String())

	add("/etc/systemd/system/pgfort-thp.service", 0o644, `# Rendered by PgFort (plan §5.2): disable Transparent Huge Pages at boot.
[Unit]
Description=PgFort: disable Transparent Huge Pages
DefaultDependencies=no
After=sysinit.target local-fs.target
Before=docker.service

[Service]
Type=oneshot
ExecStart=/bin/sh -c 'echo never > /sys/kernel/mm/transparent_hugepage/enabled; echo never > /sys/kernel/mm/transparent_hugepage/defrag'
RemainAfterExit=yes

[Install]
WantedBy=basic.target
`)

	add("/etc/security/limits.d/90-pgfort.conf", 0o644, "# Rendered by PgFort (plan §5.2).\n*    soft    nofile    1048576\n*    hard    nofile    1048576\n*    soft    nproc     65536\n*    hard    nproc     65536\n*    soft    memlock   unlimited\n*    hard    memlock   unlimited\n*    soft    core      0\n")

	mods := []string{"overlay", "br_netfilter"}
	if s.Has(spec.RoleDB) && c.Replication.Watchdog != "off" {
		mods = append(mods, "softdog")
		// Ubuntu puts softdog on the blacklist, so modules-load.d skips it at
		// boot; without /dev/watchdog Docker does not start postgres. An
		// explicit modprobe is not subject to the blacklist.
		add(watchdogUnitPath, 0o644, watchdogUnit)
		add(watchdogRulesPath, 0o644, watchdogRules)
	}
	add("/etc/modules-load.d/pgfort.conf", 0o644, "# Rendered by PgFort (plan §5.2).\n"+strings.Join(mods, "\n")+"\n")

	add("/etc/systemd/journald.conf.d/90-pgfort.conf", 0o644, "# Rendered by PgFort (plan §5.2).\n[Journal]\nSystemMaxUse=1G\nMaxRetentionSec=14day\n")

	daemon := map[string]any{
		"data-root":                dockerRoot,
		"storage-driver":           dockerDriver,
		"exec-opts":                []string{"native.cgroupdriver=systemd"},
		"log-driver":               "json-file",
		"log-opts":                 map[string]string{"max-size": "50m", "max-file": "5", "compress": "true"},
		"live-restore":             true,
		"userland-proxy":           false,
		"shutdown-timeout":         120,
		"default-ulimits":          map[string]any{"nofile": map[string]any{"Name": "nofile", "Soft": 1048576, "Hard": 1048576}},
		"bip":                      "172.31.255.1/24",
		"default-address-pools":    []map[string]any{{"base": "172.30.0.0/16", "size": 24}},
		"icc":                      false,
		"max-concurrent-downloads": 3,
	}
	if k := h.Docker; k != nil {
		daemon["data-root"] = k.Root
		delete(daemon, "storage-driver")
		if k.Driver != "" {
			daemon["storage-driver"] = k.Driver
		}
		if len(k.Features) > 0 {
			daemon["features"] = k.Features
		}
	}
	if h.labels() {
		// Docker labels containers (container_t) only with this on (plan §5b.3).
		daemon["selinux-enabled"] = true
		if m := selinuxModule(c, s); m != "" {
			add(SELinuxModulePath, 0o644, m)
		}
	}
	dj, _ := json.MarshalIndent(daemon, "", "  ")
	add("/etc/docker/daemon.json", 0o644, string(dj)+"\n")

	chronyConf := "/etc/chrony.conf"
	if !h.RHEL {
		chronyConf = "/etc/chrony/chrony.conf" // Debian and Ubuntu packages
	}
	add(chronyConf, 0o644, chrony(c, s))
	if len(h.CAPEM) > 0 {
		// Trust the controller registry without insecure-registries (plan §5.2, §13b.1).
		add(registryCAPath(c), 0o644, string(h.CAPEM))
	}

	add("/etc/logrotate.d/pgfort", 0o644, logrotate("/app/*"))
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, k, nil
}

// logrotate rotates the logs of the PgFort folders that dirs names.
func logrotate(dirs ...string) string {
	var files []string
	for _, d := range dirs {
		files = append(files, d+"/logs/*.log "+d+"/logs/*/*.log")
	}
	return "# Rendered by PgFort (plan §5.2). PostgreSQL rotates its own logs.\n" + strings.Join(files, "\n") + ` {
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
    maxsize 200M
}
`
}

func registryCAPath(c *spec.Cluster) string {
	return "/etc/docker/certs.d/" + c.Images.Registry + "/ca.crt"
}

func chrony(c *spec.Cluster, s spec.Server) string {
	var b strings.Builder
	b.WriteString("# Rendered by PgFort (plan §5.2): the controller is the time source; nodes peer\n# with each other and stay in sync (orphan mode) if the controller is down.\n")
	ctrl := c.With(spec.RoleController)
	allow := "allow " + c.Network.ClusterCIDR + "\n"
	for _, x := range c.OutsideServers() {
		allow += "allow " + x.IP + "\n"
	}
	if s.Has(spec.RoleController) {
		b.WriteString("local stratum 8\n")
		b.WriteString(allow)
	} else {
		for _, x := range ctrl {
			fmt.Fprintf(&b, "server %s iburst prefer\n", x.IP)
		}
		for _, x := range c.Servers {
			if x.Name != s.Name && !x.Has(spec.RoleController) {
				fmt.Fprintf(&b, "peer %s\n", x.IP)
			}
		}
		b.WriteString(allow)
		b.WriteString("local stratum 10 orphan\n")
	}
	b.WriteString("makestep 1 3\nrtcsync\ndriftfile /var/lib/chrony/drift\nlogdir /var/log/chrony\n")
	return b.String()
}

// HostsBlock is the managed /etc/hosts block (between the markers).
func HostsBlock(c *spec.Cluster) string {
	var b strings.Builder
	b.WriteString("# BEGIN PGFORT\n")
	names := append([]spec.Server(nil), c.Servers...)
	sort.Slice(names, func(i, j int) bool { return names[i].Name < names[j].Name })
	for _, s := range names {
		fmt.Fprintf(&b, "%-15s %s\n", s.IP, s.Name)
	}
	if c.Network.VIP != "" {
		fmt.Fprintf(&b, "%-15s %s-vip\n", c.Network.VIP, c.Name)
	}
	reg := strings.SplitN(c.Images.Registry, ":", 2)[0]
	for _, x := range c.With(spec.RoleController) {
		fmt.Fprintf(&b, "%-15s %s\n", x.IP, reg)
	}
	// Docker tries the addresses in this order: a promoted standby serves the
	// images when the first controller is gone.
	for _, ip := range c.Network.StandbyControllers {
		fmt.Fprintf(&b, "%-15s %s\n", ip, reg)
	}
	b.WriteString("# END PGFORT\n")
	return b.String()
}

// dirSpec is one /app directory with its owner and mode (plan §4.1, §4.2).
type dirSpec struct {
	path string
	uid  int
	mode string
}

func appDirs(c *spec.Cluster, s spec.Server) []dirSpec {
	d := []dirSpec{
		{"/app", 0, "0755"},
		{"/app/docker/data", 0, "0711"},
		{"/app/pgfort-agent/config/certs", 0, "0700"},
		{"/app/pgfort-agent/data/config-history", 0, "0700"},
		{"/app/pgfort-agent/logs", 0, "0750"},
	}
	if s.Has(spec.RoleDB) {
		d = append(d,
			dirSpec{"/app/postgres/config/certs", 999, "0700"},
			dirSpec{"/app/postgres/config/callbacks", 999, "0750"},
			dirSpec{"/app/postgres/data/pgdata", 999, "0700"},
			dirSpec{"/app/postgres/data/wal", 999, "0700"},
			dirSpec{"/app/postgres/logs/postgresql", 999, "0750"},
			dirSpec{"/app/postgres/logs/patroni", 999, "0750"},
			dirSpec{"/app/pgbouncer/config/certs", 1002, "0700"},
			dirSpec{"/app/pgbouncer/data", 1002, "0750"},
			dirSpec{"/app/pgbouncer/logs", 1002, "0750"},
			dirSpec{"/app/exporters/data/textfile", 65534, "0755"},
		)
	}
	if s.Has(spec.RoleDB) || s.Has(spec.RoleRepo) {
		d = append(d,
			dirSpec{"/app/pgbackrest/config/certs", 999, "0700"},
			dirSpec{"/app/pgbackrest/data/spool", 999, "0750"},
			dirSpec{"/app/pgbackrest/logs", 999, "0750"},
		)
	}
	if s.Has(spec.RoleRepo) {
		if c.RepoInstance() != "" {
			d = append(d, dirSpec{c.RepoDir() + "/config/certs", 999, "0700"}, dirSpec{c.RepoDir() + "/logs", 999, "0750"})
		}
		d = append(d, dirSpec{c.RepoDir() + "/data/repo", 999, "0750"})
	}
	if s.Has(spec.RoleMinIO) {
		// MinIO (backup repo2): data should be a mount of its own.
		d = append(d,
			dirSpec{"/app/minio/config/certs", 1006, "0700"},
			dirSpec{"/app/minio/data", 1006, "0750"},
		)
	}
	if s.Has(spec.RoleEtcd) {
		d = append(d,
			dirSpec{"/app/etcd/config/certs", 1001, "0700"},
			dirSpec{"/app/etcd/data", 1001, "0700"},
			dirSpec{"/app/etcd/logs", 1001, "0750"},
		)
	}
	if s.Has(spec.RoleLB) {
		d = append(d,
			dirSpec{"/app/haproxy/config/certs", 99, "0750"},
			dirSpec{"/app/haproxy/data", 99, "0750"},
			dirSpec{"/app/haproxy/logs", 99, "0750"},
			dirSpec{"/app/keepalived/config", 0, "0700"},
			dirSpec{"/app/keepalived/data", 0, "0700"},
			dirSpec{"/app/keepalived/logs", 0, "0750"},
		)
	}
	return d
}

// DirScript makes the service users and the directories of a server's roles.
// It is all a server needs that another cluster already prepared.
func DirScript(c *spec.Cluster, s spec.Server) string {
	var b strings.Builder
	b.WriteString("# ---- service users with fixed UIDs (plan §4.3), no login shell ----\n")
	users := [][3]string{{"postgres", "999", "/var/lib/postgresql"}, {"etcd", "1001", "/var/lib/etcd"}, {"pgbouncer", "1002", "/var/run/pgbouncer"}}
	for _, u := range users {
		// The name can belong to another program with another id, such as the
		// postgres of an older package. The files then have an id without a name,
		// which is enough for the containers.
		fmt.Fprintf(&b, "getent group %[2]s >/dev/null || getent group %[1]s >/dev/null || groupadd -r -g %[2]s %[1]s\n", u[0], u[1])
		fmt.Fprintf(&b, "getent passwd %[2]s >/dev/null || getent passwd %[1]s >/dev/null || ! getent group %[2]s >/dev/null || useradd -r -u %[2]s -g %[2]s -d %[3]s -M -s /sbin/nologin %[1]s\n", u[0], u[1], u[2])
	}

	b.WriteString("\n# ---- /app tree (plan §4.1) ----\n")
	for _, d := range appDirs(c, s) {
		if c.ServersInUse && (d.path == "/app" || d.path == dockerRoot) {
			fmt.Fprintf(&b, "[ -d %s ] || ", d.path) // it can be another program's: keep its owner and mode
		}
		fmt.Fprintf(&b, "install -d -o %d -g %d -m %s %s\n", d.uid, d.uid, d.mode, d.path)
	}
	return b.String()
}

// ApplyScript is run as root after the files are copied. It is idempotent.
func ApplyScript(c *spec.Cluster, h Host) string {
	s := h.Server
	var b strings.Builder
	b.WriteString("#!/bin/sh\n# PgFort Standards step (plan §5.2) for " + s.Name + ". Idempotent; run as root.\nset -eu\n\n")

	b.WriteString(DirScript(c, s))

	b.WriteString("\n# ---- /etc/hosts managed block ----\n")
	b.WriteString("sed -i '/^# BEGIN PGFORT$/,/^# END PGFORT$/d' /etc/hosts\ncat >> /etc/hosts <<'HOSTS'\n" + HostsBlock(c) + "HOSTS\n")

	if c.ServersInUse {
		b.WriteString(inUseScript(c, h))
		b.WriteString("\necho \"standards applied on " + s.Name + " (in use: Docker and the system settings stay as they are)\"\n")
		return b.String()
	}

	b.WriteString("\n# ---- kernel, limits, journald, THP ----\n")
	b.WriteString("modprobe -a $(grep -v '^#' /etc/modules-load.d/pgfort.conf)\n")
	b.WriteString("sysctl --system >/dev/null\n")
	b.WriteString("systemctl daemon-reload\nsystemctl enable --now pgfort-thp.service\n")
	b.WriteString("[ ! -f /etc/systemd/system/pgfort-watchdog.service ] || systemctl enable --now pgfort-watchdog.service\n")
	b.WriteString("udevadm control --reload-rules && udevadm trigger --subsystem-match=misc || true\n")
	b.WriteString("systemctl restart systemd-journald\n")

	b.WriteString("\n# ---- services that do not belong on an offline cluster node ----\n")
	if h.RHEL {
		b.WriteString("systemctl disable --now dnf-automatic.timer 2>/dev/null || true\n")
		b.WriteString("command -v tuned-adm >/dev/null && systemctl enable --now tuned && tuned-adm profile throughput-performance || true\n")
	} else {
		b.WriteString("systemctl disable --now unattended-upgrades apt-daily.timer apt-daily-upgrade.timer 2>/dev/null || true\n")
		if c.FirewallOn(s) != spec.FirewallNone {
			b.WriteString("command -v ufw >/dev/null && ufw disable || true\n")
		}
		b.WriteString("systemctl disable --now systemd-timesyncd 2>/dev/null || true\n")
	}
	b.WriteString("systemctl enable --now irqbalance 2>/dev/null || true\n")
	b.WriteString("systemctl enable chronyd 2>/dev/null || systemctl enable chrony\nsystemctl restart chronyd 2>/dev/null || systemctl restart chrony\n")

	if h.labels() {
		b.WriteString(selinuxScript(c, h))
	}
	b.WriteString(firewalldScript(c, h.Server))

	b.WriteString("\n# ---- Docker: daemon.json changed? restart (live-restore keeps containers up) ----\n")
	// live-restore counts at the stop: load it into the running daemon first, or
	// a Docker that ran without it stops the controller that runs this setup.
	b.WriteString("systemctl enable docker\nsystemctl reload docker 2>/dev/null && sleep 2 || true\nsystemctl restart docker\n")
	if s.Has(spec.RoleDB) {
		b.WriteString("\n# Hugepages take effect immediately only if memory is not fragmented; check:\ngrep -E 'HugePages_(Total|Free)' /proc/meminfo\n")
	}
	b.WriteString("\necho \"standards applied on " + s.Name + "\"\n")
	return b.String()
}
