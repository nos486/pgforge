package standards

import (
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

const (
	watchdogUnitPath  = "/etc/systemd/system/pgfort-watchdog.service"
	watchdogRulesPath = "/etc/udev/rules.d/90-pgfort-watchdog.rules"

	watchdogUnit = `# Rendered by PgFort (plan §5.2): the watchdog device before Docker starts postgres.
[Unit]
Description=PgFort: watchdog device for Patroni
DefaultDependencies=no
After=systemd-udevd.service systemd-modules-load.service
Before=docker.service

[Service]
Type=oneshot
ExecStart=/bin/sh -c '[ -e /dev/watchdog ] || modprobe softdog; udevadm settle --timeout=10'
RemainAfterExit=yes

[Install]
WantedBy=basic.target
`
	watchdogRules = "# Rendered by PgFort (plan §5.2): Patroni (uid 999) owns the watchdog.\nKERNEL==\"watchdog\", OWNER=\"999\", GROUP=\"999\", MODE=\"0660\"\n"
)

// watchdog reports whether s needs the watchdog device.
func watchdog(c *spec.Cluster, s spec.Server) bool {
	return s.Has(spec.RoleDB) && c.Replication.Watchdog != "off"
}

// inUseFiles are the host files of a server that runs other programs too
// (spec.Cluster.ServersInUse): only what PgFort cannot work without. Docker's
// daemon.json, the memory settings of the kernel, the time service, the journal
// and the limits belong to the server.
func inUseFiles(c *spec.Cluster, h Host) []render.File {
	s := h.Server
	var out []render.File
	add := func(path string, mode fs.FileMode, content string) {
		out = append(out, render.File{Path: path, Mode: mode, Content: []byte(content)})
	}
	if s.Has(spec.RoleLB) {
		add("/etc/sysctl.d/90-pgfort.conf", 0o644, "# Rendered by PgFort. This server runs other programs too, so only what HAProxy\n# needs is set: it listens on the shared address before the address is here.\nnet.ipv4.ip_nonlocal_bind = 1\n")
	}
	if watchdog(c, s) {
		add(watchdogUnitPath, 0o644, watchdogUnit)
		add(watchdogRulesPath, 0o644, watchdogRules)
	}
	if h.labels() {
		if m := selinuxModule(c, s); m != "" {
			add(SELinuxModulePath, 0o644, m)
		}
	}
	if len(h.CAPEM) > 0 {
		// Docker reads this at every pull, without a restart.
		add(registryCAPath(c), 0o644, string(h.CAPEM))
	}
	var dirs []string
	for _, d := range appDirs(c, s) {
		if p, ok := strings.CutSuffix(d.path, "/logs"); ok && !slices.Contains(dirs, p) {
			dirs = append(dirs, p)
		} else if p := path.Dir(d.path); path.Base(p) == "logs" && !slices.Contains(dirs, path.Dir(p)) {
			dirs = append(dirs, path.Dir(p))
		}
	}
	add("/etc/logrotate.d/pgfort", 0o644, logrotate(dirs...))
	slices.SortFunc(out, func(a, b render.File) int { return strings.Compare(a.Path, b.Path) })
	return out
}

// inUseScript is the rest of ApplyScript on such a server. It restarts nothing.
func inUseScript(c *spec.Cluster, h Host) string {
	s := h.Server
	var b strings.Builder
	b.WriteString("\n# ---- this server runs other programs: nothing here restarts Docker or changes its settings ----\n")
	if s.Has(spec.RoleLB) {
		b.WriteString("sysctl -q -p /etc/sysctl.d/90-pgfort.conf\n")
	}
	if watchdog(c, s) {
		b.WriteString("systemctl daemon-reload\nsystemctl enable --now pgfort-watchdog.service\n")
		b.WriteString("udevadm control --reload-rules && udevadm trigger --subsystem-match=misc || true\n")
	}
	if h.labels() {
		b.WriteString(selinuxScript(c, h))
	}
	b.WriteString(firewalldScript(c, s))
	if c.FirewallOn(s) == spec.FirewallNftables {
		// Both would filter; the person chose PgFort's rules over it.
		b.WriteString("command -v ufw >/dev/null && ufw disable || true\n")
	}
	return b.String()
}
