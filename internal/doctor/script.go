package doctor

import (
	"fmt"
	"sort"
	"strings"
)

// Script builds prereq-<hostname>.sh (plan §5c.3): an idempotent script that
// installs only what this server is missing, from the bundle's local
// repository. Package removals are listed but commented out, because removing
// conflicting packages always needs a separate approval (§5c.5).
func Script(r Report, bundleDir string) string {
	if bundleDir == "" {
		bundleDir = "/opt/pgforge-bundle"
	}
	install := map[string]bool{}
	var remove []string
	var modules []string
	for _, c := range r.Checks {
		if c.Status != Fail && c.Status != Warn {
			continue
		}
		for _, p := range c.Install {
			install[p] = true
		}
		remove = append(remove, c.Remove...)
		if c.ID == "kernel.modules" || c.ID == "kernel.watchdog" {
			for _, m := range []string{"overlay", "br_netfilter", "softdog"} {
				if strings.Contains(c.Detail, m) || (c.ID == "kernel.watchdog" && m == "softdog") {
					modules = append(modules, m)
				}
			}
		}
	}
	pkgs := make([]string, 0, len(install))
	for p := range install {
		pkgs = append(pkgs, p)
	}
	sort.Strings(pkgs)
	modules = uniq(modules)

	var b strings.Builder
	fmt.Fprintf(&b, "#!/bin/sh\n# PGForge prerequisites for %s (%s), generated %s.\n", r.Host, r.OS.Pretty, r.CheckedAt.Format("2006-01-02 15:04 MST"))
	b.WriteString("# Idempotent: installs only missing items from the offline bundle. Run as root.\n")
	b.WriteString("set -eu\n")
	fmt.Fprintf(&b, "BUNDLE=${BUNDLE:-%s}\n\n", bundleDir)
	if len(pkgs) > 0 {
		b.WriteString("# ---- packages ----\n")
		if r.OS.Family == "rpm" {
			fmt.Fprintf(&b, "cat > /etc/yum.repos.d/pgforge-%s.repo <<REPO\n[pgforge-%s]\nname=PGForge offline %s\nbaseurl=file://$BUNDLE/packages/rpm/%s\nenabled=0\ngpgcheck=0\nmodule_hotfixes=1\nREPO\n", r.OS.EL, r.OS.EL, r.OS.EL, r.OS.EL)
			fmt.Fprintf(&b, "dnf install -y --disablerepo='*' --enablerepo=pgforge-%s %s\n\n", r.OS.EL, strings.Join(pkgs, " "))
		} else {
			fmt.Fprintf(&b, "echo \"deb [trusted=yes] file://$BUNDLE/packages/deb/%s%s ./\" > /etc/apt/sources.list.d/pgforge.list\n", r.OS.ID, r.OS.Version)
			b.WriteString("apt-get update -o Dir::Etc::sourcelist=sources.list.d/pgforge.list -o Dir::Etc::sourceparts=- -o APT::Get::List-Cleanup=0\n")
			fmt.Fprintf(&b, "DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends %s\n\n", strings.Join(pkgs, " "))
		}
	}
	if len(modules) > 0 {
		b.WriteString("# ---- kernel modules (loaded now and on boot) ----\n")
		fmt.Fprintf(&b, "modprobe -a %s\n", strings.Join(modules, " "))
		fmt.Fprintf(&b, "printf '%%s\\n' %s > /etc/modules-load.d/pgforge.conf\n\n", strings.Join(modules, " "))
	}
	for _, c := range r.Checks {
		if c.ID == "docker.engine" && (install["docker-ce"] || strings.HasPrefix(c.Fix, "systemctl ")) {
			b.WriteString("systemctl enable --now docker\n\n")
		}
	}
	if len(remove) > 0 {
		b.WriteString("# ---- conflicting packages: remove only after explicit approval ----\n")
		if r.OS.Family == "rpm" {
			fmt.Fprintf(&b, "# dnf remove -y %s\n\n", strings.Join(uniq(remove), " "))
		} else {
			fmt.Fprintf(&b, "# apt-get remove -y %s\n\n", strings.Join(uniq(remove), " "))
		}
	}
	var manual []string
	for _, c := range r.Checks {
		if c.Status == Fail && !c.AutoFix {
			manual = append(manual, fmt.Sprintf("#   - %s: %s", c.Title, c.Detail))
		}
	}
	if len(manual) > 0 {
		b.WriteString("# ---- needs manual action (not handled by this script) ----\n")
		b.WriteString(strings.Join(manual, "\n") + "\n\n")
	}
	b.WriteString("echo \"prerequisites applied; run pgforge-check again\"\n")
	return b.String()
}

func uniq(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
