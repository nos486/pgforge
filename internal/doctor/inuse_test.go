package doctor

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

const oldID = "3f1c0e5d9a7b3f1c0e5d9a7b3f1c0e5d9a7b3f1c0e5d9a7b3f1c0e5d9a7b1234"

// withOldDatabase is a server where a PostgreSQL container publishes 5432.
func withOldDatabase(name, project string) *fake {
	h := rhel9DB()
	h.files["/proc/net/tcp"] += "   1: 00000000:1538 00000000:0000 0A\n"
	h.cmds["docker ps -a --no-trunc --format "+containerFormat] = oldID + "|" + name + "|postgres:15|" + project + "|/srv/db|running|0.0.0.0:5432->5432/tcp, [::]:5432->5432/tcp\n"
	h.cmds["sh -c "+listenersScript] = "22|sshd|0::/system.slice/sshd.service \n5432|docker-proxy|0::/system.slice/docker.service \n"
	return h
}

func detail(r Report, id string) string {
	for _, c := range r.Checks {
		if c.ID == id {
			return c.Detail + " " + c.Fix
		}
	}
	return ""
}

func TestServerInUse(t *testing.T) {
	h := withOldDatabase("shop-db", "shop")
	h.cmds["docker version --format {{.Server.Version}}"] = "27.5.1\n"
	h.cmds["rpm -q podman"] = "podman-4.0"
	h.dirs["/var/lib/pgsql"] = nil
	h.dirs["/app"] = []string{"docker", "shop"}
	delete(h.bins, "chronyd")
	delete(h.dirs, "/sys/module/softdog")
	delete(h.files, "/dev/watchdog")

	o := opts(t)
	if r := Run(context.Background(), h, o); r.Ready || status(r, "host.in_use") != Fail || status(r, "docker.engine") != Fail {
		t.Fatal("a server with other containers must not be prepared as a blank one")
	}

	o.InUse, o.NoWatchdog, o.Firewall = true, true, spec.FirewallNone
	o.Ports = []int{5442, 6432}
	r := Run(context.Background(), h, o)
	if !r.Ready {
		for _, c := range r.Checks {
			if c.Required && c.Status == Fail {
				t.Errorf("%s: %s", c.ID, c.Detail)
			}
		}
		t.Fatal("not ready")
	}
	for _, c := range r.Checks {
		if c.Status != Pass && (len(c.Install) > 0 || len(c.Remove) > 0) {
			t.Errorf("%s changes packages: %v %v", c.ID, c.Install, c.Remove)
		}
	}
	if !slices.Equal(r.Busy, []int{22, 5432}) || len(r.Others) != 1 || r.Others[0].Name != "shop-db" {
		t.Fatalf("busy %v, others %v", r.Busy, r.Others)
	}

	o.Ports = []int{5432}
	if r := Run(context.Background(), h, o); status(r, "conflict.ports") != Fail || !strings.Contains(detail(r, "conflict.ports"), "5432 (shop-db)") {
		t.Fatal(detail(r, "conflict.ports"))
	}
	h.cmds["docker version --format {{.Server.Version}}"] = "24.0.7\n"
	r = Run(context.Background(), h, o)
	for _, c := range r.Checks {
		if c.ID == "docker.engine" && (c.Status != Fail || len(c.Install) > 0) {
			t.Fatalf("an old Docker in use is never upgraded: %+v", c)
		}
	}
}

// docker compose replaces the containers of a project with the same name.
func TestNamesOfPgFortAreTaken(t *testing.T) {
	for _, tc := range []struct {
		name, project string
		roles         []spec.Role
		want          Status
	}{
		{"shop-db", "shop", nil, Pass},
		{"postgres", "", nil, Fail},
		{"postgres-db-1", "postgres", nil, Fail},
		{"postgres", "", []spec.Role{spec.RoleDB}, Fail},
		{"postgres", "", []spec.Role{spec.RoleRepo}, Pass},
	} {
		o := opts(t)
		o.InUse, o.Roles = true, tc.roles
		if got := status(Run(context.Background(), withOldDatabase(tc.name, tc.project), o), "conflict.containers"); got != tc.want {
			t.Errorf("%+v: %s", tc, got)
		}
	}
}

func TestOwnContainersAreNotForeign(t *testing.T) {
	h := withOldDatabase("shop-db", "shop")
	own := strings.Repeat("ab", 32)
	h.files["/app/pgfort-agent/docker-compose.yml"] = "# Rendered by PgFort"
	h.dirs["/app/pgfort-agent"] = []string{"docker-compose.yml"}
	h.files["/app/postgres/docker-compose.yml"] = "# Rendered by PgFort"
	h.dirs["/app/postgres"] = []string{"docker-compose.yml"}
	h.cmds["docker ps -a --no-trunc --format "+containerFormat] += own + "|postgres|reg.example:5000/pgfort/postgres:18|postgres|/app/postgres|running|\n"
	h.cmds["sh -c "+listenersScript] += "5442|postgres|0::/system.slice/docker-" + own + ".scope \n"
	h.files["/proc/net/tcp"] += "   2: 0100007F:1542 00000000:0000 0A\n"
	o := opts(t)
	o.InUse, o.Ports = true, []int{5442}
	r := Run(context.Background(), h, o)
	for _, id := range []string{"conflict.ports", "conflict.containers", "conflict.folders", "host.in_use"} {
		if status(r, id) != Pass {
			t.Errorf("%s: %s", id, detail(r, id))
		}
	}
}

func TestForeignFolders(t *testing.T) {
	h := rhel9DB()
	h.dirs["/app/postgres"] = []string{"data"}
	if r := Run(context.Background(), h, opts(t)); status(r, "conflict.folders") != Fail {
		t.Fatal("data of another program in /app/postgres")
	}
	h.dirs["/app/pgfort-agent"] = []string{"data"} // a setup that stopped halfway made the folder
	if r := Run(context.Background(), h, opts(t)); status(r, "conflict.folders") != Pass {
		t.Fatal(detail(r, "conflict.folders"))
	}
	h.files["/app/postgres/compose.yaml"] = "services: {}"
	if r := Run(context.Background(), h, opts(t)); status(r, "conflict.folders") != Fail {
		t.Fatal("the compose file of another program in /app/postgres")
	}
}

func TestFirewallLeftAlone(t *testing.T) {
	h, o := rhel9DB(), opts(t)
	o.Firewall = spec.FirewallNone
	delete(h.bins, "nft")
	if r := Run(context.Background(), h, o); !r.Ready || status(r, "net.firewall") != Pass || status(r, "tools") != Pass {
		t.Fatal(detail(r, "net.firewall"))
	}
	h.cmds["ufw status"] = "Status: active\n"
	r := Run(context.Background(), h, o)
	if status(r, "net.firewall") != Warn || !strings.Contains(detail(r, "net.firewall"), "5432, 6432") {
		t.Fatal(detail(r, "net.firewall"))
	}
}

func TestParseContainers(t *testing.T) {
	cs := parseContainers("a|x|img|||running|0.0.0.0:8000-8002->8000-8002/tcp, 5432/tcp\nb|y|img|p|/d|exited|\nbroken\n")
	if len(cs) != 2 || !slices.Equal(cs[0].ports, []int{8000, 8001, 8002}) || !cs[0].Running || cs[1].Running || cs[1].Dir != "/d" {
		t.Fatalf("%+v", cs)
	}
}
