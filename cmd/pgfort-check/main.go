// Command pgfort-check runs the Prerequisites Doctor on the local server
// without the controller and without SSH (plan §5c.4). Its JSON output can be
// uploaded to the panel; -script writes prereq-<hostname>.sh for this server.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/nos486/pgfort"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/doctor"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/version"
)

// rolePorts are the default ports each role listens on (plan §6.2).
var rolePorts = map[spec.Role][]int{
	spec.RoleDB:         {5432, 6432, 8008, 8432, 9100, 9187, 9127},
	spec.RoleEtcd:       {2379, 2380, 2381, 9100},
	spec.RoleLB:         {5432, 5433, 7000, 8405, 9100},
	spec.RoleRepo:       {8432, 9100},
	spec.RoleMinIO:      {9000},
	spec.RoleController: {443, 5000},
}

func main() {
	roles := flag.String("roles", "db,etcd", "comma-separated roles of this server: db, etcd, lb, repo, minio, controller")
	ports := flag.String("ports", "", "comma-separated ports that must be free (default: from the roles)")
	asJSON := flag.Bool("json", false, "print the report as JSON")
	script := flag.String("script", "", "write the prerequisites script to this file (e.g. prereq-$(hostname).sh)")
	bundleDir := flag.String("bundle", "/opt/pgfort-bundle", "bundle location used by the generated script")
	compatPath := flag.String("compat", "", "compat.yaml (default: the one built into this binary)")
	pg := flag.Int("pg", 18, "PostgreSQL major")
	prod := flag.Bool("production", false, "apply production resource recommendations")
	inUse := flag.Bool("in-use", false, "the server runs other programs, which must go on (servers_in_use)")
	root := flag.String("root", "/", "host filesystem root")
	showVersion := flag.Bool("version", false, "print version")
	flag.Parse()
	if *showVersion {
		fmt.Printf("pgfort-check %s (%s)\n", version.Version, version.Commit)
		return
	}

	var cf *compat.File
	var err error
	if *compatPath != "" {
		cf, err = compat.Load(*compatPath)
	} else {
		cf, err = compat.Parse(pgfort.CompatYAML)
	}
	if err != nil {
		fail(err)
	}
	o := doctor.Options{Compat: cf, PGMaj: *pg, Production: *prod, InUse: *inUse, NoWatchdog: *inUse}
	seen := map[int]bool{}
	for _, r := range strings.Split(*roles, ",") {
		role := spec.Role(strings.TrimSpace(r))
		if _, ok := rolePorts[role]; !ok {
			fail(fmt.Errorf("unknown role %q", r))
		}
		o.Roles = append(o.Roles, role)
		if *ports == "" {
			for _, p := range rolePorts[role] {
				if !seen[p] {
					seen[p] = true
					o.Ports = append(o.Ports, p)
				}
			}
		}
	}
	for _, p := range strings.Split(*ports, ",") {
		if p = strings.TrimSpace(p); p != "" {
			n, err := strconv.Atoi(p)
			if err != nil {
				fail(fmt.Errorf("invalid port %q", p))
			}
			o.Ports = append(o.Ports, n)
		}
	}

	r := doctor.Run(context.Background(), doctor.Local{Root: *root}, o)
	if *script != "" {
		if err := os.WriteFile(*script, []byte(doctor.Script(r, *bundleDir)), 0o750); err != nil {
			fail(err)
		}
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
	} else {
		fmt.Printf("%s  %s  kernel %s  %d CPU  %d MB  roles=%s\n\n", r.Host, r.OS.Pretty, r.Kernel, r.CPUs, r.MemMB, strings.Join(r.Roles, ","))
		for _, c := range r.Checks {
			req := " "
			if c.Required {
				req = "*"
			}
			fmt.Printf("%-5s %s %-60s %s\n", strings.ToUpper(string(c.Status)), req, c.Title, c.Detail)
			if c.Fix != "" && (c.Status == doctor.Fail || c.Status == doctor.Warn) {
				fmt.Printf("        fix: %s\n", c.Fix)
			}
		}
		if r.Ready {
			fmt.Println("\nREADY: all required checks passed (* = required)")
		} else {
			fmt.Println("\nNOT READY: fix the failed required checks (* = required)")
		}
		if *script != "" {
			fmt.Println("script written to", *script)
		}
	}
	if !r.Ready {
		os.Exit(1)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(2)
}
