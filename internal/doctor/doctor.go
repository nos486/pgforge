package doctor

import (
	"bufio"
	"context"
	"fmt"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/spec"
)

// Status of one check.
type Status string

const (
	Pass Status = "pass"
	Warn Status = "warn"
	Fail Status = "fail"
	Skip Status = "skip"
)

// Check is one row of the server × prerequisite matrix (§5c.3).
type Check struct {
	ID       string `json:"id"`
	Category string `json:"category"`
	Title    string `json:"title"`
	Required bool   `json:"required"`
	Status   Status `json:"status"`
	Detail   string `json:"detail"`
	// Fix is the exact command for this OS (copyable), when one exists.
	Fix string `json:"fix,omitempty"`
	// AutoFix means PgFort can install/fix it itself after approval in the Plan.
	AutoFix bool `json:"auto_fix"`
	// Packages that the fix installs or removes (for the per-server script).
	Install []string `json:"install,omitempty"`
	Remove  []string `json:"remove,omitempty"`
}

// OS describes the host distribution.
type OS struct {
	ID      string `json:"id"`
	Version string `json:"version"`
	Pretty  string `json:"pretty"`
	Family  string `json:"family"` // rpm | deb
	EL      string `json:"el,omitempty"`
}

// Report is the result for one server.
type Report struct {
	Host      string    `json:"host"`
	Roles     []string  `json:"roles"`
	OS        OS        `json:"os"`
	Kernel    string    `json:"kernel"`
	Arch      string    `json:"arch"`
	CPUs      int       `json:"cpus"`
	MemMB     int       `json:"mem_mb"`
	MemUsedMB int       `json:"mem_used_mb,omitempty"`
	Checks    []Check   `json:"checks"`
	Ready     bool      `json:"ready"`
	CheckedAt time.Time `json:"checked_at"`
	// Others are the containers that are not PgFort's, and Busy the ports
	// something other than PgFort listens on.
	Others []Container `json:"others,omitempty"`
	Busy   []int       `json:"busy,omitempty"`
}

// Options select what is checked.
type Options struct {
	Roles  []spec.Role
	Compat *compat.File
	PGMaj  int
	// Ports that must be free on this server (from the cluster spec).
	Ports []int
	// Clock is the controller's clock, for the skew check. Nil skips it.
	Clock func() time.Time
	// Production applies the production resource minimums as warnings.
	Production bool
	// AppPath is the /app mount point (default /app).
	AppPath string
	// Firewall is the cluster's firewall backend (spec.Network.Firewall);
	// empty when the check runs without a cluster spec.
	Firewall string
	// InUse: the server runs other programs, which must go on
	// (spec.Cluster.ServersInUse). Docker and the system stay as they are.
	InUse bool
	// NoWatchdog: the cluster runs without the watchdog.
	NoWatchdog bool
}

// Minimum resources by role (plan §3.3).
type minimum struct{ CPU, RAMMB int }

var minimums = map[spec.Role]minimum{
	spec.RoleDB:         {4, 8 * 1024},
	spec.RoleEtcd:       {2, 4 * 1024},
	spec.RoleLB:         {2, 2 * 1024},
	spec.RoleRepo:       {4, 8 * 1024},
	spec.RoleMinIO:      {2, 4 * 1024},
	spec.RoleController: {4, 8 * 1024},
}

// usableMB is the MemTotal to expect on a machine sold with ramMB: the kernel
// image, the firmware and (on RHEL) the kdump reservation are not counted, so
// an 8 GB RHEL 9 VM reports about 7680 MB and a 2 GB one about 1770 MB.
func usableMB(ramMB int) int { return ramMB * 85 / 100 }

// minimumFor is the least a server with these roles needs. Colocated roles
// share the host: the largest of each counts.
func minimumFor(roles []spec.Role) minimum {
	need := minimum{}
	for _, r := range roles {
		need.CPU = max(need.CPU, minimums[r].CPU)
		need.RAMMB = max(need.RAMMB, minimums[r].RAMMB)
	}
	return need
}

// SizeCheck is the id of the check TooSmall stands for.
const SizeCheck = "res.cpu_ram"

// TooSmall says what a server lacks for its roles ("" when it is enough). It
// is the same rule as the res.cpu_ram check, for facts read by the agent.
func TooSmall(roles []spec.Role, cpus, memMB int) string {
	need := minimumFor(roles)
	if cpus >= need.CPU && memMB >= usableMB(need.RAMMB) {
		return ""
	}
	return fmt.Sprintf("%d CPU / %d MB, needs at least %d CPU / %d MB", cpus, memMB, need.CPU, need.RAMMB)
}

// xfsMagic is the statfs f_type of XFS.
const xfsMagic = 0x58465342

// Fixed UIDs of plan §4.3 and the names PgFort creates for them.
var fixedUIDs = map[int]string{999: "postgres", 1001: "etcd", 1002: "pgbouncer", 99: "haproxy"}

func has(roles []spec.Role, r spec.Role) bool {
	for _, x := range roles {
		if x == r {
			return true
		}
	}
	return false
}

// Run executes every check and returns the report.
func Run(ctx context.Context, h Host, o Options) Report {
	if o.AppPath == "" {
		o.AppPath = "/app"
	}
	r := Report{Arch: runtime.GOARCH, CheckedAt: time.Now().UTC()}
	for _, x := range o.Roles {
		r.Roles = append(r.Roles, string(x))
	}
	if b, err := h.ReadFile("/etc/hostname"); err == nil {
		r.Host = strings.TrimSpace(string(b))
	}
	if b, err := h.ReadFile("/proc/sys/kernel/hostname"); err == nil && r.Host == "" {
		r.Host = strings.TrimSpace(string(b))
	}
	r.OS = readOS(h)
	if b, err := h.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		r.Kernel = strings.TrimSpace(string(b))
	}
	r.CPUs = cpuCount(h)
	r.MemMB = memMB(h, "MemTotal:")
	if free := memMB(h, "MemAvailable:"); free > 0 {
		r.MemUsedMB = r.MemMB - free
	}

	c := &collector{h: h, o: o, r: &r, ctx: ctx}
	c.look()
	c.osChecks()
	c.resourceChecks()
	c.dockerChecks()
	c.toolChecks()
	c.kernelChecks()
	c.filesystemChecks()
	c.conflictChecks()
	c.inUseChecks()
	c.securityChecks()
	c.firewallChecks()
	c.timeChecks()

	r.Ready = true
	for _, x := range r.Checks {
		if x.Required && x.Status == Fail {
			r.Ready = false
		}
	}
	return r
}

type collector struct {
	h   Host
	o   Options
	r   *Report
	ctx context.Context
	// Set by look: the containers on the server, and who holds a port that
	// PgFort does not ("" when that is not known).
	own, others []Container
	holders     map[int]string
}

func (c *collector) add(ch Check) { c.r.Checks = append(c.r.Checks, ch) }

func (c *collector) rpm() bool { return c.r.OS.Family == "rpm" }

// pkgInstalled asks the package manager.
func (c *collector) pkgInstalled(name string) bool {
	if c.rpm() {
		_, err := c.h.Run(c.ctx, "rpm", "-q", name)
		return err == nil
	}
	out, err := c.h.Run(c.ctx, "dpkg-query", "-W", "-f=${Status}", name)
	return err == nil && strings.Contains(out, "install ok installed")
}

func (c *collector) installCmd(pkgs ...string) string {
	if c.rpm() {
		return "dnf install -y --disablerepo='*' --enablerepo=pgfort-" + c.r.OS.EL + " " + strings.Join(pkgs, " ")
	}
	return "apt-get install -y " + strings.Join(pkgs, " ")
}

func readOS(h Host) OS {
	var o OS
	b, err := h.ReadFile("/etc/os-release")
	if err != nil {
		return o
	}
	kv := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(string(b)))
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), "="); ok {
			kv[k] = strings.Trim(v, `"'`)
		}
	}
	o.ID, o.Version, o.Pretty = kv["ID"], kv["VERSION_ID"], kv["PRETTY_NAME"]
	switch o.ID {
	case "rhel", "rocky", "almalinux", "alma", "centos", "ol":
		o.Family = "rpm"
		o.EL = "el" + strings.SplitN(o.Version, ".", 2)[0]
	case "ubuntu", "debian":
		o.Family = "deb"
	}
	return o
}

func cpuCount(h Host) int {
	b, err := h.ReadFile("/proc/cpuinfo")
	if err != nil {
		return runtime.NumCPU()
	}
	n := 0
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "processor") {
			n++
		}
	}
	if n == 0 {
		return runtime.NumCPU()
	}
	return n
}

func memMB(h Host, key string) int {
	b, err := h.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == key {
			kb, _ := strconv.Atoi(f[1])
			return kb / 1024
		}
	}
	return 0
}

func (c *collector) osChecks() {
	o := c.r.OS
	ch := Check{ID: "os.version", Category: "os", Title: "Operating system version and architecture", Required: true}
	switch {
	case o.ID == "":
		ch.Status, ch.Detail = Fail, "/etc/os-release not readable"
	case c.o.Compat == nil:
		ch.Status, ch.Detail = Skip, "compat.yaml not loaded"
	default:
		row, ok := c.o.Compat.Find(c.o.PGMaj)
		if !ok {
			ch.Status, ch.Detail = Fail, fmt.Sprintf("PostgreSQL %d not in compat.yaml", c.o.PGMaj)
			break
		}
		hc := c.o.Compat.CheckHost(row, o.ID, o.Version, c.r.Arch)
		if hc.Supported {
			ch.Status, ch.Detail = Pass, o.Pretty+" "+c.r.Arch
		} else {
			ch.Status, ch.Detail = Fail, hc.Reason
			if o.Family == "rpm" && strings.HasPrefix(o.Version, "8.") {
				ch.Fix = "In-place upgrade to 8.10 from an offline RHEL 8.10 repository: dnf distro-sync --releasever=8.10 (done by the system team, plan §5b.1)"
			}
		}
	}
	c.add(ch)

	kmin := "5.4"
	if o.Family == "rpm" {
		kmin = "4.18"
	}
	k := Check{ID: "os.kernel", Category: "os", Title: "Kernel version", Required: true, Detail: c.r.Kernel}
	switch {
	case c.r.Kernel == "":
		k.Status = Skip
	case compat.CompareVersions(c.r.Kernel, kmin) >= 0:
		k.Status = Pass
	default:
		k.Status, k.Detail = Fail, fmt.Sprintf("kernel %s is older than %s", c.r.Kernel, kmin)
	}
	c.add(k)

	cg := Check{ID: "os.cgroup", Category: "os", Title: "cgroup", Required: true}
	if _, err := c.h.Stat("/sys/fs/cgroup/cgroup.controllers"); err == nil {
		cg.Status, cg.Detail = Pass, "cgroup v2"
	} else if o.Family == "rpm" && strings.HasPrefix(o.Version, "8") {
		cg.Status, cg.Detail = Pass, "cgroup v1 (supported on RHEL 8)"
	} else {
		cg.Status, cg.Detail = Warn, "cgroup v1 on a distribution that should use v2"
	}
	c.add(cg)

	hn := Check{ID: "os.hostname", Category: "os", Title: "Unique, valid hostname", Required: true, Detail: c.r.Host}
	if c.r.Host == "" || strings.Contains(c.r.Host, "_") || c.r.Host == "localhost" {
		hn.Status = Fail
		hn.Detail = fmt.Sprintf("hostname %q is empty, localhost or contains '_'", c.r.Host)
		hn.Fix = "hostnamectl set-hostname <name>"
	} else {
		hn.Status = Pass
	}
	c.add(hn)
}

func (c *collector) resourceChecks() {
	need := minimumFor(c.o.Roles)
	ch := Check{ID: SizeCheck, Category: "resources", Title: "CPU and RAM for the server's roles", Required: true}
	switch {
	case need.CPU == 0:
		ch.Status, ch.Detail = Skip, "no role given"
	case c.r.CPUs < need.CPU || c.r.MemMB < usableMB(need.RAMMB):
		ch.Status = Fail
		ch.Detail = fmt.Sprintf("%d CPU / %d MB; role needs at least %d CPU / %d MB", c.r.CPUs, c.r.MemMB, need.CPU, need.RAMMB)
	case c.o.Production && has(c.o.Roles, spec.RoleDB) && (c.r.CPUs < 16 || c.r.MemMB < usableMB(64*1024)):
		ch.Status = Warn
		ch.Detail = fmt.Sprintf("%d CPU / %d MB; production DB recommendation is 16 CPU / 64 GB", c.r.CPUs, c.r.MemMB)
	default:
		ch.Status, ch.Detail = Pass, fmt.Sprintf("%d CPU / %d MB", c.r.CPUs, c.r.MemMB)
	}
	c.add(ch)

	sw := Check{ID: "res.swap", Category: "resources", Title: "Swap of 2-4 GB", Required: false}
	swap := memMB(c.h, "SwapTotal:")
	switch {
	case swap == 0:
		sw.Status, sw.Detail = Warn, "no swap; plan §5.2 keeps 2-4GB with swappiness=1 to soften sudden OOM"
	default:
		sw.Status, sw.Detail = Pass, fmt.Sprintf("%d MB", swap)
	}
	c.add(sw)
}

// DockerMissing is the detail of docker.engine on a server without Docker.
const DockerMissing = "docker is not installed"

// inUseDocker is the oldest Docker PgFort leaves in place on a server in use:
// the client in the agent speaks API 1.44 and later.
const inUseDocker = "25.0"

var dockerVersionRE = regexp.MustCompile(`(\d+\.\d+\.\d+)`)

func (c *collector) dockerChecks() {
	pkgs := []string{"docker-ce", "docker-ce-cli", "containerd.io", "docker-compose-plugin"}
	d := Check{ID: "docker.engine", Category: "docker", Title: "Docker Engine 29.x and compose plugin", Required: true, AutoFix: true}
	if !c.h.LookPath("docker") {
		d.Status, d.Detail = Fail, DockerMissing
		d.Install, d.Fix = pkgs, c.installCmd(pkgs...)
	} else {
		out, _ := c.h.Run(c.ctx, "docker", "version", "--format", "{{.Server.Version}}")
		v := dockerVersionRE.FindString(out)
		switch {
		case v == "":
			d.Status, d.Detail, d.Fix = Fail, "docker daemon is not running", "systemctl enable --now docker"
		case c.o.InUse && compat.CompareVersions(v, inUseDocker) >= 0 && compat.CompareVersions(v, "29.0") < 0:
			d.Status, d.Detail = Warn, "docker "+v+" stays as it is, because this server is in use; PgFort is tested with 29"
			if _, err := c.h.Run(c.ctx, "docker", "compose", "version"); err != nil {
				d.Status, d.Detail = Fail, "docker compose plugin missing"
				d.Install, d.Fix = []string{"docker-compose-plugin"}, c.installCmd("docker-compose-plugin")
			}
		case c.o.InUse && compat.CompareVersions(v, inUseDocker) < 0:
			d.Status, d.AutoFix = Fail, false
			d.Detail = "docker " + v + " is older than " + inUseDocker + ", and PgFort cannot work with it. PgFort does not upgrade it, because this server is in use and an upgrade can restart its containers; upgrade it yourself at a quiet hour"
		case compat.CompareVersions(v, "29.0") < 0:
			d.Status, d.Detail = Fail, "docker "+v+" is older than 29.0"
			d.Install, d.Fix = pkgs, c.installCmd(pkgs...)
		default:
			d.Status, d.Detail = Pass, "docker "+v
			if _, err := c.h.Run(c.ctx, "docker", "compose", "version"); err != nil {
				d.Status, d.Detail = Fail, "docker compose plugin missing"
				d.Install, d.Fix = []string{"docker-compose-plugin"}, c.installCmd("docker-compose-plugin")
			}
		}
	}
	c.add(d)

	var conflicts []string
	cands := []string{"docker.io", "containerd", "runc", "podman-docker"}
	if c.rpm() {
		cands = []string{"podman", "buildah", "runc", "containers-common", "podman-docker"}
	}
	for _, p := range cands {
		if c.pkgInstalled(p) {
			conflicts = append(conflicts, p)
		}
	}
	cf := Check{ID: "docker.conflicts", Category: "docker", Title: "No conflicting container packages", Required: true, AutoFix: true}
	if len(conflicts) == 0 {
		cf.Status, cf.Detail = Pass, "none"
	} else if c.o.InUse {
		cf.Status, cf.Detail = Warn, "installed: "+strings.Join(conflicts, ", ")+"; they stay, because this server is in use"
	} else {
		cf.Status, cf.Detail, cf.Remove = Fail, "installed: "+strings.Join(conflicts, ", ")+" (removal needs a separate approval)", conflicts
		if c.rpm() {
			cf.Fix = "dnf remove -y " + strings.Join(conflicts, " ")
		} else {
			cf.Fix = "apt-get remove -y " + strings.Join(conflicts, " ")
		}
	}
	c.add(cf)
}

func (c *collector) toolChecks() {
	type tool struct{ bin, pkgRPM, pkgDEB string }
	tools := []tool{{"chronyd", "chrony", "chrony"}, {"tar", "tar", "tar"}, {"zstd", "zstd", "zstd"}, {"ip", "iproute", "iproute2"}, {"mkfs.xfs", "xfsprogs", "xfsprogs"}, {"lvs", "lvm2", "lvm2"}}
	if c.rpm() {
		tools = append(tools, tool{"tuned-adm", "tuned", ""})
	}
	fw := c.h.LookPath("nft") || c.h.LookPath("firewall-cmd") || c.o.Firewall == spec.FirewallNone || c.o.InUse && c.o.Firewall == ""
	var missing []string
	for _, t := range tools {
		if c.o.InUse && (t.bin == "chronyd" || t.bin == "tuned-adm") {
			continue // the server keeps its own time service and tuning
		}
		if !c.h.LookPath(t.bin) {
			p := t.pkgDEB
			if c.rpm() {
				p = t.pkgRPM
			}
			if p != "" {
				missing = append(missing, p)
			}
		}
	}
	if !fw {
		missing = append(missing, "nftables")
	}
	ch := Check{ID: "tools", Category: "tools", Title: "Base tools (chrony, nftables/firewalld, tar, zstd, iproute, xfsprogs, lvm2)", Required: true, AutoFix: true}
	if len(missing) == 0 {
		ch.Status, ch.Detail = Pass, "all present"
	} else {
		sort.Strings(missing)
		ch.Status, ch.Detail, ch.Install, ch.Fix = Fail, "missing: "+strings.Join(missing, ", "), missing, c.installCmd(missing...)
	}
	c.add(ch)
}

func (c *collector) kernelChecks() {
	mods := []string{"overlay", "br_netfilter"}
	if c.o.InUse {
		mods = mods[:1] // the other one changes how bridged traffic is filtered
	}
	if has(c.o.Roles, spec.RoleDB) && !c.o.NoWatchdog {
		mods = append(mods, "softdog")
	}
	var missing []string
	for _, m := range mods {
		if _, err := c.h.Stat("/sys/module/" + m); err != nil {
			missing = append(missing, m)
		}
	}
	ch := Check{ID: "kernel.modules", Category: "kernel", Title: "Kernel modules overlay, br_netfilter, softdog", Required: true, AutoFix: true}
	if len(missing) == 0 {
		ch.Status, ch.Detail = Pass, strings.Join(mods, ", ")
	} else {
		ch.Status, ch.Detail = Fail, "not loaded: "+strings.Join(missing, ", ")
		ch.Fix = "modprobe -a " + strings.Join(missing, " ") + " && printf '%s\\n' " + strings.Join(missing, " ") + " > /etc/modules-load.d/pgfort.conf"
	}
	c.add(ch)

	if has(c.o.Roles, spec.RoleDB) && !c.o.NoWatchdog {
		w := Check{ID: "kernel.watchdog", Category: "kernel", Title: "/dev/watchdog or softdog", Required: true, AutoFix: true}
		if _, err := c.h.Stat("/dev/watchdog"); err == nil {
			w.Status, w.Detail = Pass, "/dev/watchdog present"
		} else {
			w.Status, w.Detail, w.Fix = Fail, "/dev/watchdog missing", "modprobe softdog"
		}
		c.add(w)
	}

	thp := Check{ID: "kernel.thp", Category: "kernel", Title: "Transparent Huge Pages disabled", Required: false, AutoFix: true}
	if b, err := c.h.ReadFile("/sys/kernel/mm/transparent_hugepage/enabled"); err == nil {
		if strings.Contains(string(b), "[never]") {
			thp.Status, thp.Detail = Pass, "never"
		} else {
			thp.Status, thp.Detail = Warn, strings.TrimSpace(string(b))+" (Standards step installs pgfort-thp.service)"
		}
	} else {
		thp.Status = Skip
	}
	c.add(thp)
}

// statfs returns the free space in GB of the file system at path and whether
// it is XFS: directly on this machine, with stat(1) over SSH.
func (c *collector) statfs(path string) (freeGB int64, xfs, ok bool) {
	if l, isLocal := c.h.(Local); isLocal {
		var st syscall.Statfs_t
		if syscall.Statfs(l.p(path), &st) != nil {
			return 0, false, false
		}
		return int64(st.Bavail) * int64(st.Bsize) >> 30, st.Type == xfsMagic, true
	}
	out, err := c.h.Run(c.ctx, "stat", "-f", "-c", "%a %S %T", path)
	f := strings.Fields(out)
	if err != nil || len(f) < 3 {
		return 0, false, false
	}
	blocks, err1 := strconv.ParseInt(f[0], 10, 64)
	size, err2 := strconv.ParseInt(f[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false, false
	}
	return blocks * size >> 30, f[2] == "xfs", true
}

func (c *collector) filesystemChecks() {
	app := c.o.AppPath
	fsc := Check{ID: "fs.app", Category: "filesystem", Title: "/app free space and filesystem type", Required: true}
	st, err := c.h.Stat(app)
	if err != nil || !st.IsDir() {
		fsc.Status, fsc.Detail = Warn, app+" does not exist yet (separate LV + XFS recommended, plan §4.4)"
		c.add(fsc)
		return
	}
	if free, xfs, ok := c.statfs(app); ok {
		fsc.Detail = fmt.Sprintf("%d GB free", free)
		switch {
		case free < 20:
			fsc.Status = Fail
			fsc.Detail += "; at least 20 GB required"
		case xfs:
			fsc.Status = Pass
			fsc.Detail += ", xfs"
		default:
			fsc.Status = Warn
			fsc.Detail += ", not xfs (XFS recommended)"
		}
	} else {
		fsc.Status = Skip
	}
	c.add(fsc)

	if out, err := c.h.Run(c.ctx, "xfs_info", app); err == nil {
		f := Check{ID: "fs.ftype", Category: "filesystem", Title: "XFS with ftype=1 (required by overlay2)", Required: true}
		if strings.Contains(out, "ftype=1") {
			f.Status, f.Detail = Pass, "ftype=1"
		} else {
			f.Status, f.Detail = Fail, "ftype=0: overlay2 cannot run here; reformat with mkfs.xfs -n ftype=1"
		}
		c.add(f)
	}
}

// managed reports whether PgFort is already installed on the server.
func (c *collector) managed() bool {
	for _, p := range []string{"pgfort-agent", "pgfort"} {
		if _, err := c.h.Stat(c.o.AppPath + "/" + p + "/docker-compose.yml"); err == nil {
			return true
		}
	}
	return false
}

// listening returns ports in LISTEN state from /proc/net/tcp{,6}.
func listening(h Host) map[int]bool {
	out := map[int]bool{}
	for _, p := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		b, err := h.ReadFile(p)
		if err != nil {
			continue
		}
		for i, l := range strings.Split(string(b), "\n") {
			f := strings.Fields(l)
			if i == 0 || len(f) < 4 || f[3] != "0A" {
				continue
			}
			if _, port, ok := strings.Cut(f[1], ":"); ok {
				if n, err := strconv.ParseInt(port, 16, 32); err == nil {
					out[int(n)] = true
				}
			}
		}
	}
	return out
}

func (c *collector) conflictChecks() {
	if len(c.o.Ports) > 0 {
		var busy []string
		foreign := false
		for _, p := range c.o.Ports {
			who, taken := c.holders[p]
			if !taken {
				continue
			}
			if who == "" {
				busy = append(busy, strconv.Itoa(p))
				continue
			}
			foreign = true
			busy = append(busy, fmt.Sprintf("%d (%s)", p, who))
		}
		ch := Check{ID: "conflict.ports", Category: "conflicts", Title: "Required ports are free", Required: true}
		if len(busy) == 0 {
			ch.Status, ch.Detail = Pass, "free"
		} else if c.managed() && !foreign {
			// The controller host after install.sh, or a server that is bootstrapped again.
			ch.Status, ch.Detail = Warn, "in use: "+strings.Join(busy, ", ")+" (PgFort already runs on this server)"
		} else {
			ch.Status, ch.Detail = Fail, "in use: "+strings.Join(busy, ", ")+". Choose other ports for the cluster (network.ports), or stop what uses them"
		}
		c.add(ch)
	}

	pg := Check{ID: "conflict.postgres", Category: "conflicts", Title: "No existing PostgreSQL on the host", Required: true}
	var found []string
	for _, p := range []string{"/var/lib/pgsql", "/var/lib/postgresql", "/usr/pgsql-18", "/usr/lib/postgresql"} {
		if _, err := c.h.Stat(p); err == nil {
			found = append(found, p)
		}
	}
	if len(found) == 0 {
		pg.Status, pg.Detail = Pass, "none"
	} else if c.o.InUse {
		pg.Status, pg.Detail = Warn, "found "+strings.Join(found, ", ")+"; it stays as it is, and the cluster needs other ports than it has"
	} else {
		pg.Status, pg.Detail = Fail, "found "+strings.Join(found, ", ")+" (adopt or remove explicitly)"
	}
	c.add(pg)

	app := Check{ID: "conflict.app", Category: "conflicts", Title: "/app is empty or owned by PgFort", Required: true}
	ents, err := c.h.ReadDir(c.o.AppPath)
	var foreign []string
	known := map[string]bool{"postgres": true, "pgbackrest": true, "etcd": true, "pgbouncer": true, "haproxy": true, "keepalived": true, "exporters": true, "pgfort-agent": true, "docker": true, "pgfort": true, "registry": true, "chrony": true, "victoriametrics": true, "vmalert": true, "alertmanager": true, "grafana": true, "loki": true, "alloy": true, "minio": true, spec.EntryProject: true, "lost+found": true}
	if err == nil {
		for _, e := range ents {
			if !known[e.Name()] && !strings.HasPrefix(e.Name(), "pgbackrest-repo-") {
				foreign = append(foreign, e.Name())
			}
		}
	}
	if len(foreign) == 0 {
		app.Status, app.Detail = Pass, "ok"
	} else if c.o.InUse {
		app.Status, app.Detail = Warn, "other entries in /app: "+strings.Join(foreign, ", ")+"; they stay as they are"
	} else {
		app.Status, app.Detail = Fail, "unexpected entries in /app: "+strings.Join(foreign, ", ")
	}
	c.add(app)

	fo := Check{ID: "conflict.folders", Category: "conflicts", Title: "No other program uses a folder of PgFort", Required: true, Status: Pass, Detail: "ok"}
	if l := c.foreignFolders(); len(l) > 0 {
		fo.Status, fo.Detail = Fail, "not from PgFort: "+strings.Join(l, ", ")+". PgFort would write its own files there; move them to another folder"
	}
	c.add(fo)

	u := Check{ID: "conflict.uid", Category: "conflicts", Title: "Fixed UIDs/GIDs 999/1001/1002/99 free or acknowledged", Required: false}
	b, _ := c.h.ReadFile("/etc/passwd")
	var clash []string
	for _, l := range strings.Split(string(b), "\n") {
		f := strings.Split(l, ":")
		if len(f) < 3 {
			continue
		}
		uid, _ := strconv.Atoi(f[2])
		if want, ok := fixedUIDs[uid]; ok && f[0] != want {
			clash = append(clash, fmt.Sprintf("%d=%s (expected %s)", uid, f[0], want))
		}
	}
	if len(clash) == 0 {
		u.Status, u.Detail = Pass, "no clash"
	} else {
		sort.Strings(clash)
		u.Status, u.Detail = Warn, strings.Join(clash, ", ")+"; numeric ownership still works but must be acknowledged (plan §4.3)"
	}
	c.add(u)
}

func (c *collector) securityChecks() {
	se := Check{ID: "sec.selinux", Category: "security", Title: "SELinux", Required: c.rpm()}
	b, err := c.h.ReadFile("/sys/fs/selinux/enforce")
	switch {
	case err != nil:
		se.Status, se.Detail = Pass, "disabled / not present"
		if c.rpm() {
			se.Status, se.Detail = Warn, "SELinux disabled; enforcing is supported and recommended on RHEL"
		}
	case strings.TrimSpace(string(b)) == "1":
		se.Detail = "enforcing"
		if c.rpm() && (!c.pkgInstalled("container-selinux") || !c.pkgInstalled("policycoreutils-python-utils")) {
			se.Status = Fail
			se.Detail += "; container-selinux and policycoreutils-python-utils are required"
			se.AutoFix, se.Install = true, []string{"container-selinux", "policycoreutils-python-utils"}
			se.Fix = c.installCmd(se.Install...)
		} else {
			se.Status = Pass
		}
	default:
		se.Status, se.Detail = Pass, "permissive"
	}
	c.add(se)

	if c.rpm() {
		if b, err := c.h.ReadFile("/proc/sys/crypto/fips_enabled"); err == nil && strings.TrimSpace(string(b)) == "1" {
			c.add(Check{ID: "sec.fips", Category: "security", Title: "FIPS mode", Status: Warn, Detail: "FIPS mode is on: TLS ciphers are restricted; use the FIPS-compatible build (plan §5b.5)"})
		}
		if out, err := c.h.Run(c.ctx, "systemctl", "is-active", "fapolicyd"); err == nil && strings.TrimSpace(out) == "active" {
			c.add(Check{ID: "sec.fapolicyd", Category: "security", Title: "fapolicyd", Status: Warn, Detail: "fapolicyd may block binaries under /app; a trust rule is added by the Standards step"})
		}
		if b, err := c.h.ReadFile("/etc/crypto-policies/config"); err == nil && strings.TrimSpace(string(b)) == "LEGACY" {
			c.add(Check{ID: "sec.crypto_policy", Category: "security", Title: "crypto-policies", Status: Warn, Detail: "LEGACY policy; DEFAULT or FUTURE recommended"})
		}
	}
}

func (c *collector) timeChecks() {
	ch := Check{ID: "time.skew", Category: "time", Title: "Clock skew to the controller below 500ms", Required: true, AutoFix: true}
	if c.o.Clock == nil {
		ch.Status, ch.Detail = Skip, "no reference clock (run from the controller to check)"
	} else {
		// Read the server's clock and compare it with the middle of the
		// round trip, so that a slow connection does not look like skew.
		before := c.o.Clock()
		out, err := c.h.Run(c.ctx, "date", "+%s.%N")
		after := c.o.Clock()
		sec, perr := strconv.ParseFloat(strings.TrimSpace(out), 64)
		if err != nil || perr != nil {
			ch.Status, ch.Detail = Skip, "the server's clock could not be read"
			c.add(ch)
			return
		}
		d := time.Unix(0, int64(sec*1e9)).Sub(before.Add(after.Sub(before) / 2))
		if d < 0 {
			d = -d
		}
		if d < 500*time.Millisecond {
			ch.Status, ch.Detail = Pass, d.Round(time.Millisecond).String()
		} else {
			ch.Status, ch.Detail = Fail, "skew "+d.Round(time.Millisecond).String()
			ch.Fix = "chronyc makestep (after chrony points at the controller)"
			if c.o.InUse {
				ch.AutoFix = false
				ch.Detail += "; PgFort leaves the time service alone on a server in use. Set the clocks of the servers and of the controller from the same source"
				ch.Fix = "timedatectl set-ntp true"
			}
		}
	}
	c.add(ch)
}
