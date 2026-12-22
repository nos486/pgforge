package standards

import (
	"fmt"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// SELinuxModulePath holds the PGForge policy module in CIL, which semodule
// loads without a compiler on the node (plan §5b.3).
const SELinuxModulePath = "/etc/pgforge/selinux/pgforge.cil"

// labels is true when the Standards step manages SELinux: an rpm-family host
// in enforcing mode (container-selinux is the RHEL policy for containers).
func (h Host) labels() bool { return h.RHEL && h.SELinux }

// selinuxModule returns the CIL rules a server needs on top of
// container-selinux, or "" when it needs none. Every container except the
// agent runs as container_t; these rules add only what our containers need:
// Patroni's watchdog device and keepalived's VRRP and VIP management.
func selinuxModule(c *spec.Cluster, s spec.Server) string {
	var rules []string
	if s.Has(spec.RoleDB) && c.Replication.Watchdog != "off" {
		rules = append(rules,
			"; Patroni keeps /dev/watchdog open (passed with devices: in the postgres compose).",
			"(allow container_t watchdog_device_t (chr_file (getattr open read write ioctl)))")
	}
	if s.Has(spec.RoleLB) {
		rules = append(rules,
			"; keepalived (host network, NET_ADMIN, NET_RAW): VRRP adverts and the VIP.",
			"(allow container_t self (capability (net_admin net_raw net_broadcast)))",
			"(allow container_t self (rawip_socket (create bind connect getattr setopt getopt read write)))",
			"(allow container_t self (netlink_route_socket (create bind getattr setopt getopt read write nlmsg_read nlmsg_write)))")
	}
	if len(rules) == 0 {
		return ""
	}
	return "; Rendered by PGForge (plan §5b.3) for " + s.Name + ". Loaded with: semodule -i " + SELinuxModulePath + "\n" +
		strings.Join(rules, "\n") + "\n"
}

// selinuxScript is the SELinux part of the Standards step (plan §5b.3). It
// never disables or loosens SELinux beyond the rules above and the booleans
// that the node's storage needs.
func selinuxScript(c *spec.Cluster, h Host) string {
	s := h.Server
	var b strings.Builder
	b.WriteString("\n# ---- SELinux (plan §5b.3): label /app once for containers ----\n")
	b.WriteString("semanage fcontext -l | grep -q '^/app(/.\\*)?' || semanage fcontext -a -t container_file_t '/app(/.*)?'\n")
	b.WriteString("# Docker's data-root lives under /app: label it like /var/lib/docker, not container_file_t.\n")
	b.WriteString("semanage fcontext -a -e /var/lib/docker /app/docker/data 2>/dev/null || semanage fcontext -l -C | grep -q '^/app/docker/data = /var/lib/docker'\n")
	b.WriteString("restorecon -R /app\n")
	// Only the type counts: restorecon keeps the SELinux user of the creator.
	b.WriteString("stat -c %C /app | grep -q ':container_file_t:' || { echo 'SELinux: /app is not labeled container_file_t' >&2; exit 1; }\n")
	b.WriteString("[ \"$(stat -c %C /app/docker/data | cut -d: -f3)\" = \"$(matchpathcon -n /var/lib/docker | cut -d: -f3)\" ] || { echo 'SELinux: /app/docker/data is not labeled like /var/lib/docker' >&2; exit 1; }\n")

	b.WriteString("\n# ---- SELinux policy module: only what our containers need ----\n")
	if selinuxModule(c, s) != "" {
		fmt.Fprintf(&b, "if ! semodule -l | grep -qx pgforge || ! cmp -s %[1]s %[1]s.loaded; then\n  semodule -i %[1]s && cp %[1]s %[1]s.loaded\nfi\n", SELinuxModulePath)
	} else {
		fmt.Fprintf(&b, "if semodule -l | grep -qx pgforge; then semodule -r pgforge; fi\nrm -f %s.loaded\n", SELinuxModulePath)
	}

	b.WriteString("\n# ---- SELinux booleans: only for storage that cannot carry labels ----\n")
	var dirs []string
	for _, d := range appDirs(c, s) {
		if strings.Contains(d.path, "/data") {
			dirs = append(dirs, d.path)
		}
	}
	b.WriteString("nfs=; cifs=\nfor d in " + strings.Join(dirs, " ") + "; do\n")
	b.WriteString("  case \"$(stat -f -c %T \"$d\" 2>/dev/null)\" in nfs*) nfs=1 ;; cifs|smb2) cifs=1 ;; esac\ndone\n")
	b.WriteString("[ -z \"$nfs\" ] || setsebool -P virt_use_nfs 1\n[ -z \"$cifs\" ] || setsebool -P virt_use_samba 1\n")
	return b.String()
}

// firewalldScript prepares the firewalld backend (plan §5b.4). PGForge never
// starts, stops or reconfigures firewalld itself; it only adds its policy.
func firewalldScript(c *spec.Cluster, s spec.Server) string {
	if c.FirewallOn(s) != spec.FirewallFirewalld {
		return ""
	}
	return "\n# ---- firewalld backend (plan §5b.4): the agent manages policies/pgforge.xml ----\n" +
		"systemctl is-active --quiet firewalld || { echo 'network.firewall is firewalld but firewalld is not running' >&2; exit 1; }\n" +
		"install -d -m 0750 /etc/firewalld/policies\n"
}

// SELinuxProbe is the pre-flight of plan §5b.3, run after the agent image is
// on the node: a throwaway container (container_t, no network) writes to every
// service directory under /app, then the audit log is searched for container
// denials. Any denial fails the bootstrap with the AVC lines.
func SELinuxProbe(c *spec.Cluster, s spec.Server, image string) string {
	var mounts, paths []string
	for _, d := range appDirs(c, s) {
		if d.uid == 0 {
			continue // Docker's data-root, the agent and keepalived: not written by confined containers
		}
		mounts = append(mounts, "-v "+d.path+":/probe"+d.path)
		paths = append(paths, "/probe"+d.path)
	}
	var b strings.Builder
	b.WriteString("set -u\nrc=0\n")
	if len(paths) > 0 {
		fmt.Fprintf(&b, "docker run --rm --network none --entrypoint /bin/sh %s %s -c 'rc=0; for d in %s; do if touch \"$d/.pgforge-selinux-probe\" 2>/dev/null; then rm -f \"$d/.pgforge-selinux-probe\"; else echo \"cannot write ${d#/probe}\"; rc=1; fi; done; exit $rc' </dev/null || rc=1\n",
			strings.Join(mounts, " "), image, strings.Join(paths, " "))
	}
	// This script arrives on stdin, which ausearch would read instead of the audit log.
	b.WriteString("avc=$(ausearch --input-logs -m AVC,USER_AVC -ts recent </dev/null 2>/dev/null | grep -E 'scontext=[^ ]*:container_t:' | tail -n 5)\n")
	b.WriteString("if [ -n \"$avc\" ]; then echo \"$avc\"; rc=1; fi\n")
	b.WriteString("[ $rc -eq 0 ] && echo 'no SELinux denials for containers'\nexit $rc\n")
	return b.String()
}
