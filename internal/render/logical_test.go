package render

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestLogicalJobs(t *testing.T) {
	c := example(t)
	repo := c.With(spec.RoleRepo)[0].Name
	c.Backup.CipherRequired = true
	c.Backup.Logical = []spec.LogicalBackup{
		{Name: "orders", Level: "table", Database: "shop", Tables: []string{"public.orders"}, Store: repo, Schedule: "0 3 * * *", Keep: 3},
		{Name: "paused", Level: "database", Database: "shop", Store: repo, Schedule: "off", Keep: 3},
	}
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, sv := range c.Servers {
		f := find(all[sv.Name], LogicalJobsPath)
		if !sv.Has(spec.RoleDB) && !sv.Has(spec.RoleRepo) {
			if f != nil {
				t.Errorf("%s has a schedule file", sv.Name)
			}
			continue
		}
		if f == nil || f.Mode != 0o600 {
			t.Fatalf("%s: %v", sv.Name, f)
		}
		var j LogicalJobs
		if err := json.Unmarshal(f.Content, &j); err != nil {
			t.Fatal(err)
		}
		secrets := SecretNames(f.Content)
		if sv.Name != repo {
			// An empty list, and no secrets, where nothing is stored.
			if len(j.Jobs) != 0 || len(secrets) != 0 {
				t.Errorf("%s: %s", sv.Name, f.Content)
			}
			continue
		}
		if len(j.Jobs) != 1 || j.Jobs[0].Name != "orders" || len(j.Hosts) != len(c.With(spec.RoleDB)) || !slices.Contains(secrets, SecretLogicalCipher) || !slices.Contains(secrets, "pg_superuser") {
			t.Errorf("%s", f.Content)
		}
	}
}

// On a server that several clusters use, each has its own schedule file.
func TestLogicalJobsOwnInstance(t *testing.T) {
	c := example(t)
	c.Backup.OwnInstance = true
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, sv := range c.Servers {
		own, plain := find(all[sv.Name], LogicalJobsFile(c.Name)) != nil, find(all[sv.Name], LogicalJobsPath) != nil
		if own != sv.Has(spec.RoleRepo) || plain != (sv.Has(spec.RoleDB) && !sv.Has(spec.RoleRepo)) {
			t.Errorf("%s: own %v, plain %v", sv.Name, own, plain)
		}
	}
}
