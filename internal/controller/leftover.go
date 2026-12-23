package controller

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/doctor"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// A server can hold the data of a cluster that PGForge does not manage: one
// that was removed, or one of another controller. An installation on top of
// it would start PostgreSQL with that data and other passwords.

// leftoverScript prints what is there: "data db", "data etcd", and
// "state NAME VERSION SAVED" for every cluster whose settings the agent keeps.
const leftoverScript = `[ ! -e /app/postgres/data/pgdata/PG_VERSION ] || echo "data db"
[ ! -e /app/etcd/data/member ] || echo "data etcd"
for f in /app/pgforge-agent/data/controller/state/*.json; do [ ! -e "$f" ] || { n=${f##*/}; echo "state ${n%.json}" $(sed -n 's/^  "version": \([0-9]*\),*$/\1/p' "$f") $(sed -n 's/^  "updated_at": "\([^"]*\)",*$/\1/p' "$f"); }; done`

// leftover is the check of a server for such data, nil when there is none.
func (s *Server) leftover(ctx context.Context, rm interface {
	Run(ctx context.Context, cmd string, stdin []byte) (string, error)
}, ip string, controller bool) *doctor.Check {
	out, err := rm.Run(ctx, leftoverScript, nil)
	if err != nil {
		return nil
	}
	var roles []spec.Role
	var states []string
	for _, l := range strings.Split(out, "\n") {
		switch kind, v, _ := strings.Cut(strings.TrimSpace(l), " "); kind {
		case "data":
			roles = append(roles, spec.Role(v))
		case "state":
			states = append(states, v)
		}
	}
	if len(roles) == 0 {
		return nil
	}
	// Data of a cluster that this controller knows is no surprise: a setup is
	// repeated, or a server that was taken out comes back.
	known := false
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil
	}
	for _, row := range rows {
		c, _, err := s.loadDRSpec(ctx, row.Name)
		if err != nil {
			continue
		}
		for _, sv := range c.Servers {
			if addr(sv.IP) == addr(ip) {
				known = true
				roles = slices.DeleteFunc(roles, sv.Has)
			}
		}
	}
	var names []string
	for _, st := range states {
		f := append(strings.Fields(st), "", "", "")
		_, err := s.Store.GetCluster(ctx, f[0])
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			continue
		}
		// After a removal another cluster can have the name.
		version, _ := strconv.Atoi(f[1])
		if err == nil && (f[2] == "" || s.savedHere(ctx, f[0], version, f[2])) {
			if !known {
				roles = nil // it belongs to that cluster
			}
			continue
		}
		names = append(names, f[0])
	}
	if len(roles) == 0 {
		return nil
	}
	var removed []string
	if l, err := s.Store.RemovedClusters(ctx); err == nil {
		for _, rec := range l {
			if slices.Contains(names, rec.Name) && !slices.Contains(removed, rec.Name) {
				removed = append(removed, rec.Name)
			}
		}
	}
	return leftoverCheck(roles, names, removed, controller)
}

func leftoverCheck(roles []spec.Role, states, removed []string, controller bool) *doctor.Check {
	var what, projects, dirs []string
	if slices.Contains(roles, spec.RoleDB) {
		what, projects = append(what, "a PostgreSQL database"), append(projects, "pgbouncer", "postgres")
		dirs = append(dirs, "/app/postgres/data/pgdata", "/app/postgres/data/wal")
	}
	if slices.Contains(roles, spec.RoleEtcd) {
		what, projects = append(what, "the data of etcd"), append(projects, "etcd")
		dirs = append(dirs, "/app/etcd/data")
	}
	of := "a cluster that PGForge does not manage"
	if len(states) > 0 {
		of = "cluster " + strings.Join(states, " or ") + ", which PGForge does not manage"
	}
	need := ""
	if len(removed) > 0 {
		need = " If you need it, take " + strings.Join(removed, " or ") + " back (Clusters, Removed clusters, in the detailed view; a new cluster with that name has to go first)."
	}
	list := "/app/*/"
	if controller {
		// The controller runs there too, and the agent may serve other clusters.
		list = "/app/" + strings.Join(projects, "/ /app/") + "/"
	}
	// Nothing is moved while a service still runs on it. The new directories
	// belong to the user of the old ones: the controller's server is not
	// prepared again.
	stop := `for d in ` + list + `; do [ ! -f $d/docker-compose.yml ] || docker compose --project-directory $d down || exit 1; done`
	move := `for d in ` + strings.Join(dirs, " ") + `; do [ ! -d $d ] || { mv $d $d.$T && mkdir -m 700 $d && chown --reference=$d.$T $d; } || exit 1; done`
	return &doctor.Check{ID: "leftover", Category: "data", Title: "Data of another cluster", Required: true, Status: doctor.Fail,
		Detail: "this server holds " + strings.Join(what, " and ") + " of " + of + "." + need + " If nobody needs it, stop its services and move the data away as root, and delete it later.",
		Fix:    "(T=old-$(date +%s); " + stop + "; " + move + ")"}
}
