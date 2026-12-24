package doctor

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/nos486/pgfort/internal/spec"
)

// What else runs on a server: PgFort shares it with other programs only when
// the person says that the server is in use, and never takes over a container
// or a folder that is not its own.

// Container is a container on the server.
type Container struct {
	ID      string `json:"-"`
	Name    string `json:"name"`
	Image   string `json:"image"`
	Project string `json:"project,omitempty"` // of docker compose
	Dir     string `json:"-"`
	Running bool   `json:"running"`
	ports   []int  // published to the network
}

const containerFormat = `{{.ID}}|{{.Names}}|{{.Image}}|{{.Label "com.docker.compose.project"}}|{{.Label "com.docker.compose.project.working_dir"}}|{{.State}}|{{.Ports}}`

// publishedRE finds "0.0.0.0:8000-8010->" in the ports of docker ps.
var publishedRE = regexp.MustCompile(`(\S*):(\d+)(?:-(\d+))?->`)

func parseContainers(out string) []Container {
	var cs []Container
	for _, l := range strings.Split(out, "\n") {
		f := strings.SplitN(strings.TrimSpace(l), "|", 7)
		if len(f) < 7 {
			continue
		}
		c := Container{ID: f[0], Name: f[1], Image: f[2], Project: f[3], Dir: f[4], Running: f[5] == "running" || f[5] == "restarting" || f[5] == "paused"}
		for _, m := range publishedRE.FindAllStringSubmatch(f[6], -1) {
			from, _ := strconv.Atoi(m[2])
			to := from
			if m[3] != "" {
				to, _ = strconv.Atoi(m[3])
			}
			for p := from; p <= to; p++ {
				if !slices.Contains(c.ports, p) {
					c.ports = append(c.ports, p)
				}
			}
		}
		cs = append(cs, c)
	}
	return cs
}

// listenersScript prints "port|program|control groups" for every listening
// TCP socket; the last field holds the id of the container.
const listenersScript = `ss -H -ltnp | while read -r _ _ _ l _ u; do
  p=$(printf %s "$u" | sed -n 's/^users:(("[^"]*",pid=\([0-9]*\),.*/\1/p')
  n=$(printf %s "$u" | sed -n 's/^users:(("\([^"]*\)".*/\1/p')
  g=; [ -z "$p" ] || g=$(tr '\n' ' ' < "/proc/$p/cgroup" 2>/dev/null) || g=
  echo "${l##*:}|$n|$g"
done`

// look reads the containers and the listening ports once. A server without
// Docker, or a login that may not see them, leaves them empty.
func (c *collector) look() {
	if out, err := c.h.Run(c.ctx, "docker", "ps", "-a", "--no-trunc", "--format", containerFormat); err == nil {
		for _, x := range parseContainers(out) {
			if !c.ours(x) {
				c.others = append(c.others, x)
			} else {
				c.own = append(c.own, x)
			}
		}
	}
	c.r.Others = c.others

	c.holders = map[int]string{}
	for p := range listening(c.h) {
		c.holders[p] = "" // not known
	}
	out, _ := c.h.Run(c.ctx, "sh", "-c", listenersScript)
	for _, l := range strings.Split(out, "\n") {
		f := strings.SplitN(strings.TrimSpace(l), "|", 3)
		if len(f) < 3 {
			continue
		}
		port, err := strconv.Atoi(f[0])
		if err != nil || f[1] == "" {
			continue
		}
		in := func(cs []Container) string {
			for _, x := range cs {
				if x.ID != "" && strings.Contains(f[2], x.ID) {
					return x.Name
				}
			}
			return ""
		}
		if in(c.own) != "" {
			if c.holders[port] == "" {
				delete(c.holders, port)
			}
			continue
		}
		who := in(c.others)
		if who == "" {
			who = f[1]
		}
		c.holders[port] = who
	}
	// Docker sends the traffic of a published port to the container, whatever
	// listens on the server itself.
	for _, x := range c.others {
		if x.Running {
			for _, p := range x.ports {
				c.holders[p] = x.Name
			}
		}
	}
	for p := range c.holders {
		c.r.Busy = append(c.r.Busy, p)
	}
	sort.Ints(c.r.Busy)
}

// ours reports whether PgFort started a container. A name alone proves
// nothing: "postgres" is a common name for a container.
func (c *collector) ours(x Container) bool {
	if strings.Contains("/"+x.Image, "/pgfort/") {
		return true
	}
	// An image of a site's own registry, started from PgFort's compose file.
	return x.Dir != "" && path.Dir(x.Dir) == c.o.AppPath && c.rendered(x.Dir+"/docker-compose.yml")
}

func (c *collector) rendered(file string) bool {
	b, err := c.h.ReadFile(file)
	return err == nil && strings.Contains(string(b), "Rendered by PgFort")
}

// nodeProjects are the compose projects of PgFort on a server, and the
// containers in them, by role. "" is on every server.
var nodeProjects = map[spec.Role]map[string][]string{
	"":             {"pgfort-agent": {"pgfort-agent"}, "exporters": {"node-exporter"}},
	spec.RoleDB:    {"postgres": {"postgres", "pgbackrest-server"}, "pgbouncer": {"pgbouncer"}, "exporters": {"node-exporter", "postgres-exporter", "pgbouncer-exporter"}},
	spec.RoleEtcd:  {"etcd": {"etcd"}},
	spec.RoleLB:    {"haproxy": {"haproxy"}, "keepalived": {"keepalived"}},
	spec.RoleRepo:  {"pgbackrest": {"pgbackrest"}},
	spec.RoleMinIO: {"minio": {"minio"}},
}

// reserved are the projects and containers of the roles; without roles (the
// first look at a server) those of every role but MinIO, which is optional.
func reserved(roles []spec.Role) (projects, names map[string]bool) {
	projects, names = map[string]bool{}, map[string]bool{}
	for r, ps := range nodeProjects {
		if r != "" && !has(roles, r) && (len(roles) > 0 || r == spec.RoleMinIO) {
			continue
		}
		for p, cs := range ps {
			projects[p] = true
			for _, n := range cs {
				names[n] = true
			}
		}
	}
	return projects, names
}

// inUseChecks compares the containers that are not PgFort's with its own.
func (c *collector) inUseChecks() {
	projects, names := reserved(c.o.Roles)
	var taken []string
	var fix []string
	running := []string{}
	for _, x := range c.others {
		if x.Running {
			running = append(running, x.Name)
		}
		switch {
		case projects[x.Project]:
			// docker compose would take the container for an old one of
			// PgFort's project, and replace or remove it.
			taken = append(taken, fmt.Sprintf("%s (compose project %q)", x.Name, x.Project))
			fix = append(fix, fmt.Sprintf("start the project of %s under another name: docker compose -p <another name>, with the same volumes", x.Name))
		case names[x.Name]:
			taken = append(taken, x.Name)
			fix = append(fix, fmt.Sprintf("docker rename %s old-%s", x.Name, x.Name))
		}
	}
	n := Check{ID: "conflict.containers", Category: "conflicts", Title: "No other container has a name PgFort uses", Required: true, Status: Pass, Detail: "none"}
	if len(taken) > 0 {
		n.Status, n.Detail, n.Fix = Fail, "taken: "+strings.Join(taken, ", "), strings.Join(fix, "; ")
	}
	c.add(n)

	u := Check{ID: "host.in_use", Category: "conflicts", Title: "The server is blank, or marked as in use", Required: true, Status: Pass, Detail: "no other containers"}
	if len(running) > 0 {
		sort.Strings(running)
		u.Detail = "other containers run here: " + strings.Join(running, ", ")
		if !c.o.InUse {
			u.Detail += ". On a blank server PgFort sets up Docker and the system for itself, which can stop them. Choose \"Other programs or a database, and they must go on\" (servers_in_use: true)"
			u.Status = Fail
			if c.managed() {
				u.Status = Warn // it was set up long ago
			}
		}
	}
	c.add(u)
}

// foreignFolders are folders in /app that have a name PgFort uses and belong
// to something else.
func (c *collector) foreignFolders() []string {
	if _, err := c.h.Stat(c.o.AppPath + "/pgfort-agent"); err == nil {
		// Prepared by PgFort: its folders exist before their compose files.
		return c.foreignCompose()
	}
	var out []string
	projects, _ := reserved(c.o.Roles)
	for p := range projects {
		dir := c.o.AppPath + "/" + p
		if ents, err := c.h.ReadDir(dir); err == nil && len(ents) > 0 && !c.rendered(dir+"/docker-compose.yml") {
			out = append(out, dir)
		}
	}
	sort.Strings(out)
	return out
}

func (c *collector) foreignCompose() []string {
	var out []string
	projects, _ := reserved(c.o.Roles)
	for p := range projects {
		for _, f := range []string{"docker-compose.yml", "docker-compose.yaml", "compose.yml", "compose.yaml"} {
			file := c.o.AppPath + "/" + p + "/" + f
			if _, err := c.h.Stat(file); err == nil && !c.rendered(file) {
				out = append(out, file)
			}
		}
	}
	sort.Strings(out)
	return out
}
