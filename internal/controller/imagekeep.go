package controller

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/registry"
)

// keptLibrary is a TimescaleDB version that databases use and only the
// running image can serve: the update moves its libraries to the new image.
type keptLibrary struct {
	version string
	from    *registry.PGImage
}

// timescaleInUse are the TimescaleDB versions the databases have, each with
// its databases. known is false when the databases cannot be asked.
func (s *Server) timescaleInUse(ctx context.Context, p *UpdatePlan) (used map[string][]string, known bool) {
	if p.before.DR.StandbyOf != nil {
		return nil, false
	}
	_, n, _, err := s.primaryObjects(ctx, p.before)
	if err != nil {
		return nil, false
	}
	live, err := n.Objects(ctx)
	if err != nil {
		return nil, false
	}
	used = map[string][]string{}
	for _, d := range live.Databases {
		for _, e := range d.Extensions {
			if e.Name == "timescaledb" {
				used[e.Version] = append(used[e.Version], d.Name)
			}
		}
	}
	return used, true
}

// keepTimescale makes sure that the new image can serve the TimescaleDB
// version of every database. ALTER EXTENSION UPDATE runs only after every
// server has the new image, and an image rollback comes before no such step at
// all, so until then the databases need the libraries they have now.
func (s *Server) keepTimescale(ctx context.Context, p *UpdatePlan) {
	if s.Bundles == nil || s.Bundles.Registry == nil || p.Blocked || p.before.Images.Postgres == p.after.Images.Postgres {
		return
	}
	reg, major := s.Bundles.Registry, p.after.PGMajor
	used, known := s.timescaleInUse(ctx, p)
	if known && len(used) == 0 && !strings.Contains(p.after.Images.Postgres, "-ext-") {
		return
	}
	// The target: the image underneath and the packages it gets.
	target, pkgs := (*registry.PGImage)(nil), []extpkg.Package(nil)
	var err error
	if p.composed != nil {
		target, pkgs = p.on, p.composed.Packages
	} else if target, err = reg.Open(ctx, p.after.Images.Postgres); err == nil {
		pkgs = target.Packages
	}
	var prof *extpkg.Profile
	if err == nil {
		prof, err = s.profile(ctx, target)
	}
	if err != nil {
		p.check("warning", "cannot read which TimescaleDB versions the new image has: %v", err)
		return
	}
	var cur *registry.PGImage
	var curProf *extpkg.Profile
	if cur, err = reg.Open(ctx, p.before.Images.Postgres); err == nil {
		curProf, err = s.profile(ctx, cur)
	}
	if err != nil {
		cur, curProf = nil, &extpkg.Profile{}
	}
	if !known {
		// A standby cluster follows databases that this one cannot ask: the
		// running image's version and what was kept before.
		used = map[string][]string{}
		for _, e := range curProf.Extensions {
			if e.Name == "timescaledb" && e.PGMajor == major && e.Version != "" {
				used[e.Version] = nil
			}
		}
		if cur != nil {
			for _, x := range cur.Packages {
				if x.Kept() {
					used[x.Version] = nil
				}
			}
		}
	}

	next := slices.DeleteFunc(slices.Clone(pkgs), func(x extpkg.Package) bool { return x.Kept() && !serves(x, major, used) })
	has := func(v string) bool {
		return slices.Contains(prof.Timescale(major), v) ||
			slices.ContainsFunc(next, func(x extpkg.Package) bool { return slices.Contains(x.Timescale(major), v) })
	}
	ships := ""
	for _, e := range prof.Extensions {
		if e.Name == "timescaledb" && e.PGMajor == major {
			ships = e.Version
		}
	}
	versions := make([]string, 0, len(used))
	for v := range used {
		versions = append(versions, v)
	}
	slices.SortFunc(versions, extpkg.CompareVersions)
	for _, v := range versions {
		who := "databases of the primary cluster may use"
		if known {
			who = strings.Join(used[v], ", ") + " still uses"
			if len(used[v]) > 1 {
				who = strings.Join(used[v], ", ") + " still use"
			}
		}
		if ships == "" && known {
			p.check("blocker", "%s TimescaleDB %s and the new image has no TimescaleDB", who, v)
			continue
		}
		if ships != "" && extpkg.CompareVersions(v, ships) > 0 {
			p.check("warning", "%s TimescaleDB %s, which is newer than the %s of the new image; an extension cannot go back, so these databases keep %s", who, v, ships, v)
		}
		if has(v) {
			continue
		}
		var kept *extpkg.Package
		if cur != nil {
			for i, x := range cur.Packages {
				if slices.Contains(x.Timescale(major), v) {
					kept = &cur.Packages[i]
				}
			}
		}
		switch {
		case kept != nil:
			next = append(next, *kept)
		case slices.Contains(curProf.Timescale(major), v):
			p.keep = append(p.keep, keptLibrary{version: v, from: cur})
		default:
			p.check("warning", "%s TimescaleDB %s and neither the running nor the new image has its library", who, v)
			continue
		}
		p.check("ok", "%s TimescaleDB %s: its library stays in the image until the extension is updated", who, v)
	}
	same := len(next) == len(pkgs) && !slices.ContainsFunc(next, func(x extpkg.Package) bool {
		return !slices.ContainsFunc(pkgs, func(y extpkg.Package) bool { return x.Digest == y.Digest })
	})
	if same && len(p.keep) == 0 {
		return
	}
	p.compose(target, prof, next)
}

func serves(x extpkg.Package, major int, used map[string][]string) bool {
	return slices.ContainsFunc(x.Timescale(major), func(v string) bool { _, ok := used[v]; return ok })
}

// putImage writes the plan's composed image to the registry, with the
// libraries that move over from the running image, and names it in the target.
func (s *Server) putImage(ctx context.Context, p *UpdatePlan, emit func(orchestrator.Event)) error {
	if p.composed == nil {
		return nil
	}
	reg := s.Bundles.Registry
	if len(p.keep) > 0 {
		tmp, err := os.MkdirTemp(s.Bundles.Dir, ".keep-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		pkgs := slices.Clone(p.composed.Packages)
		for _, k := range p.keep {
			b, err := reg.KeepTimescale(ctx, k.from, p.after.PGMajor, k.version, tmp)
			if err != nil {
				return err
			}
			if err := s.putPackage(ctx, b); err != nil {
				return err
			}
			pkgs = append(pkgs, b.Package)
			emit(orchestrator.Event{Stage: "image", Status: orchestrator.OK, Detail: "the libraries of TimescaleDB " + k.version + " move to the new image"})
		}
		if p.composed, err = p.on.Compose(pkgs); err != nil {
			return err
		}
	}
	if err := s.putComposed(ctx, p.composed); err != nil {
		return err
	}
	p.after.Images.Postgres = p.composed.Ref()
	return nil
}

func (s *Server) putComposed(ctx context.Context, im *registry.Composed) error {
	done, err := s.registry.gate.write(ctx)
	if err != nil {
		return err
	}
	defer done()
	return s.Bundles.Registry.PutComposed(ctx, im)
}

func (s *Server) putPackage(ctx context.Context, b *extpkg.Built) error {
	done, err := s.registry.gate.write(ctx)
	if err != nil {
		return err
	}
	defer done()
	return s.Bundles.Registry.PutPackage(ctx, b, s.now().UTC().Format(time.RFC3339))
}

// collationCheck compares what sorts text in the two images. Text indexes are
// built in that order: with other rules PostgreSQL does not find rows that are
// there, and unique indexes take duplicates.
func (s *Server) collationCheck(ctx context.Context, p *UpdatePlan, ack bool, oldBase, newBase string) {
	was, werr := s.profileOf(ctx, p.before.Images.Postgres)
	after := p.after.Images.Postgres
	if p.on != nil { // the composed image is not in the registry yet
		after = p.on.BaseRef()
	}
	is, ierr := s.profileOf(ctx, after)
	oldC, oldICU, newC, newICU := "", "", "", ""
	if werr == nil && ierr == nil {
		oldC, oldICU = was.CollationLibraries()
		newC, newICU = is.CollationLibraries()
	}
	const plan = "indexes on text columns may need REINDEX; plan the reindex, then confirm with ack_collation"
	switch {
	case oldC != "" && newC != "":
		var diff []string
		if oldC != newC {
			diff = append(diff, fmt.Sprintf("glibc %s to %s", oldC, newC))
		}
		if oldICU != "" && oldICU != newICU {
			diff = append(diff, fmt.Sprintf("ICU %s to %s", oldICU, cmp.Or(newICU, "none")))
		}
		switch {
		case len(diff) == 0:
			p.check("ok", "text keeps its sort order: glibc %s and ICU %s in both images", newC, cmp.Or(newICU, "none"))
		case ack:
			p.check("warning", "the libraries that sort text change (%s); the reindex plan was confirmed", strings.Join(diff, ", "))
		default:
			p.check("blocker", "the libraries that sort text change (%s): %s", strings.Join(diff, ", "), plan)
		}
	case oldBase == "" || newBase == "":
		p.check("warning", "the glibc and ICU versions of the running or the new PostgreSQL image are unknown; make sure they do not change (collations)")
	case oldBase != newBase && !ack:
		p.check("blocker", "the base image changes (%s to %s): glibc or ICU collations may differ and %s", oldBase, newBase, plan)
	case oldBase != newBase:
		p.check("warning", "the base image changes (%s to %s); the reindex plan was confirmed", oldBase, newBase)
	default:
		p.check("ok", "same base image (%s): glibc and ICU do not change", newBase)
	}
}

// localeCheck refuses an image without a locale that a database uses, such as
// one from before the image had more than C.UTF-8: PostgreSQL would start with it
// and refuse every connection to that database.
func (s *Server) localeCheck(ctx context.Context, p *UpdatePlan) {
	after := p.after.Images.Postgres
	if p.on != nil {
		after = p.on.BaseRef()
	}
	is, err := s.profileOf(ctx, after)
	if err != nil {
		p.check("warning", "cannot read which locales the new image has: %v", err)
		return
	}
	var live *agent.PGObjects
	if p.before.DR.StandbyOf == nil {
		if _, n, _, err := s.primaryObjects(ctx, p.before); err == nil {
			live, _ = n.Objects(ctx)
		}
	}
	unknown := live == nil
	if live != nil {
		for _, d := range live.Databases {
			unknown = unknown || len(d.Locales) == 0 // an older agent
			var missing []string
			for _, l := range d.Locales {
				if !is.HasLocale(l) {
					missing = append(missing, l)
				}
			}
			if len(missing) > 0 {
				p.check("blocker", "the database %s uses the locale %s, which the new image does not have: PostgreSQL could not open it. Choose an image that has it, or move the data to a database with another locale first", d.Name, strings.Join(missing, ", "))
			}
		}
	}
	if !unknown {
		return
	}
	if was, err := s.profileOf(ctx, p.before.Images.Postgres); err == nil && slices.ContainsFunc(was.Locales, func(l string) bool { return !is.HasLocale(l) }) {
		p.check("warning", "the new image lacks locales that the running one has, and the databases could not be asked which they use (update the agents first): a database with a missing locale cannot be opened")
	}
}

func (s *Server) profileOf(ctx context.Context, ref string) (*extpkg.Profile, error) {
	reg, err := s.registryClient()
	if err != nil {
		return nil, err
	}
	im, err := reg.Open(ctx, ref)
	if err != nil {
		return nil, err
	}
	return s.profile(ctx, im)
}

// CollationChange is a database with text sorted by the rules of another
// library version than the one that runs.
type CollationChange struct {
	Database   string   `json:"database"`
	Collations []string `json:"collations"`
}

func collationChanges(objs *agent.PGObjects) []CollationChange {
	out := []CollationChange{}
	for _, d := range objs.Databases {
		if len(d.Collations) > 0 {
			out = append(out, CollationChange{Database: d.Name, Collations: d.Collations})
		}
	}
	return out
}

// reportCollations names the databases that need a reindex after an update.
func (s *Server) reportCollations(ctx context.Context, p *UpdatePlan, emit func(orchestrator.Event)) {
	if p.before.Images.Postgres == p.after.Images.Postgres || p.after.DR.StandbyOf != nil {
		return
	}
	primary, n, _, err := s.primaryObjects(ctx, p.after)
	if err != nil {
		return
	}
	objs, err := n.Objects(ctx)
	if err != nil {
		return
	}
	for _, c := range collationChanges(objs) {
		emit(orchestrator.Event{Stage: "collations", Node: primary, Status: orchestrator.Failed, Detail: fmt.Sprintf(
			"%s has text indexes in the sort order of other library versions (%s): run REINDEX DATABASE CONCURRENTLY there, then ALTER DATABASE ... REFRESH COLLATION VERSION and ALTER COLLATION ... REFRESH VERSION",
			c.Database, strings.Join(c.Collations, ", "))})
	}
}
