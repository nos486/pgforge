package extpkg

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Extension names and package names differ in ways no rule covers; these
// are the exceptions. Everything else matches by its letters and digits.
var packageOf = map[string]string{
	"vector": "pgvector", "plpython3u": "postgresql-plpython3-%d", "plperl": "postgresql-plperl-%d", "plperlu": "postgresql-plperl-%d",
	"pltcl": "postgresql-pltcl-%d", "pltclu": "postgresql-pltcl-%d", "timescaledb_toolkit": "timescaledb-toolkit-postgresql-%d",
	"hstore_plpython3u": "postgresql-plpython3-%d", "jsonb_plpython3u": "postgresql-plpython3-%d", "ltree_plpython3u": "postgresql-plpython3-%d",
	"jsonb_plperl": "postgresql-plperl-%d", "hstore_plperl": "postgresql-plperl-%d", "bool_plperl": "postgresql-plperl-%d",
	"pldbgapi": "pldebugger", "roaringbitmap": "roaringbitmap", "plr": "plr", "pg_sphere": "pgsphere", "age": "age",
}

// preload lists the libraries that must be in shared_preload_libraries for
// extensions outside the standard image. The trial run finds out about
// extensions that refuse to be created without it; these are the ones that
// are created but do nothing.
var preload = map[string]string{
	"pg_squeeze": "pg_squeeze", "pg_stat_monitor": "pg_stat_monitor", "pglogical": "pglogical", "powa": "powa",
	"pg_show_plans": "pg_show_plans", "set_user": "set_user", "pg_failover_slots": "pg_failover_slots",
	"pg_hint_plan": "pg_hint_plan", "pg_net": "pg_net", "pgautofailover": "pgautofailover", "bdr": "bdr", "pg_tracing": "pg_tracing",
	"supautils": "supautils", "pg_documentdb_core": "pg_documentdb_core", "citus": "citus", "anon": "anon", "plprofiler": "plprofiler",
}

// PreloadOf is the library an extension needs preloaded ("" when unknown or none).
func PreloadOf(ext string) string { return preload[ext] }

var nonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

func squash(s string) string {
	return strings.TrimPrefix(nonAlnum.ReplaceAllString(strings.ToLower(s), ""), "pg")
}

// ForMajor returns the short name of an extension package of a PostgreSQL
// major: "http" for postgresql-18-http.
func ForMajor(pkg string, major int) (string, bool) {
	for _, suffix := range []string{"-dbgsym", "-dev", "-doc", "-scripts"} {
		if strings.HasSuffix(pkg, suffix) {
			return "", false
		}
	}
	m := fmt.Sprint(major)
	if s, ok := strings.CutPrefix(pkg, "postgresql-"+m+"-"); ok {
		return s, s != "jit" && !strings.HasPrefix(s, "jit-")
	}
	for _, pre := range []string{"postgresql-pl", "timescaledb-toolkit-postgresql"} {
		if s, ok := strings.CutSuffix(pkg, "-"+m); ok && strings.HasPrefix(s, pre) {
			return strings.TrimSuffix(strings.TrimPrefix(s, "postgresql-"), "-postgresql"), true
		}
	}
	return "", false
}

// FindPackage finds the package of an extension (or takes a package name as
// it is) in the indexes.
func FindPackage(name string, major int, ixs []*Index) *Available {
	want := []string{name, fmt.Sprintf("postgresql-%d-%s", major, strings.ReplaceAll(name, "_", "-"))}
	if p := packageOf[name]; strings.Contains(p, "%d") {
		want = append(want, fmt.Sprintf(p, major))
	} else if p != "" {
		want = append(want, fmt.Sprintf("postgresql-%d-%s", major, p))
	}
	for _, w := range want {
		for _, ix := range ixs {
			if a := ix.Packages[w]; a != nil {
				if _, ok := ForMajor(a.Name, major); ok {
					return a
				}
			}
		}
	}
	for _, ix := range ixs {
		var hits []string
		for n := range ix.Packages {
			if s, ok := ForMajor(n, major); ok && squash(s) == squash(name) {
				hits = append(hits, n)
			}
		}
		sort.Strings(hits)
		if len(hits) > 0 {
			return ix.Packages[hits[0]]
		}
	}
	return nil
}

// Offers lists the extension packages for a major, by name.
func Offers(major int, ixs []*Index) []*Available {
	seen := map[string]bool{}
	var out []*Available
	for _, ix := range ixs {
		for n, a := range ix.Packages {
			if _, ok := ForMajor(n, major); ok && !seen[n] {
				seen[n] = true
				out = append(out, a)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
