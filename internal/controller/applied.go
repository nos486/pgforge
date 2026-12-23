package controller

import (
	"context"
	"fmt"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// A finished Apply records its version, and later jobs that bring the servers
// to another one link to it. A job that ends in the middle does neither, so
// the version on record can be older than what the servers run. Its files
// would then start the wrong PostgreSQL, bring back the images from before an
// update, or take the DR role back.

// appliedSpec is the only way to the spec of a version for a job that writes
// its files without a person who chose that version: the finishing of servers
// that were left out, and a change of a password. It refuses a version that
// cannot be what the servers run, and says which one to apply.
func (s *Server) appliedSpec(ctx context.Context, name string, version int) (*spec.Cluster, error) {
	v, err := s.Store.GetVersion(ctx, name, version)
	if err != nil {
		return nil, err
	}
	c, _, err := parseSpec(strings.NewReader(v.Spec))
	if err != nil {
		return nil, err
	}
	newest, _, stored, err := s.storedCluster(ctx, name)
	if err != nil {
		return nil, err
	}
	was, is, how := "", "", "apply"
	switch {
	case newest.PGMajor != c.PGMajor:
		was, is = fmt.Sprintf("has PostgreSQL %d", c.PGMajor), fmt.Sprintf("has PostgreSQL %d", newest.PGMajor)
		if newest.IsStandbyCluster() {
			how = "rebuild this DR site if that is still open, then apply"
		}
	case primarySite(newest) != primarySite(c):
		was, is = siteRole(c), siteRole(newest)
	case !sameImages(newest, c):
		was, is = "has other images", "changed them"
		how = "finish the image update with Resume, or apply"
	default:
		return c, nil
	}
	return nil, errApplyFirst(fmt.Sprintf("version %d counts as applied and %s, but version %d %s: %s version %d first", version, was, stored, is, how, stored))
}

// errApplyFirst is the refusal of appliedSpec: only a person goes on.
type errApplyFirst string

func (e errApplyFirst) Error() string { return string(e) }

// sameImages leaves out what starts no service of the cluster.
func sameImages(a, b *spec.Cluster) bool {
	x := a.Images
	x.Agent, x.Registry = b.Images.Agent, b.Images.Registry
	return x == b.Images
}

// primarySite is the primary site of a DR site, "" for any other cluster.
func primarySite(c *spec.Cluster) string {
	if !c.IsStandbyCluster() {
		return ""
	}
	return c.DR.StandbyOf.Cluster
}

func siteRole(c *spec.Cluster) string {
	if p := primarySite(c); p != "" {
		return "is a DR site of " + p
	}
	return "is no DR site"
}

// sameMajor refuses c when the newest version has another PostgreSQL major:
// only an upgrade changes it.
func (s *Server) sameMajor(ctx context.Context, c *spec.Cluster) error {
	newest, _, stored, err := s.storedCluster(ctx, c.Name)
	if err == nil && newest.PGMajor != c.PGMajor {
		err = fmt.Errorf("this version has PostgreSQL %d, and the newest one, version %d, has PostgreSQL %d. Only a major upgrade or its rollback changes that", c.PGMajor, stored, newest.PGMajor)
	}
	return err
}
