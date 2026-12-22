package render

import (
	"slices"

	"github.com/nos486/pgforge/internal/spec"
)

// EntryFrom are the load balancers whose shared address connects to this
// cluster's VIP: another cluster's, or its own.
func (d data) EntryFrom() []string {
	if d.C.Entry.Enabled {
		return d.C.EntryAddresses()
	}
	return d.C.Network.EntrySources
}

// EntryOwn are the pool settings of this cluster's own databases that the
// shared address must follow, without those that have a route.
func (d data) EntryOwn() []spec.PgBouncerDB {
	return slices.DeleteFunc(slices.Clone(d.C.PgBouncer.Databases), func(p spec.PgBouncerDB) bool {
		return slices.ContainsFunc(d.C.Entry.Routes, func(r spec.EntryRoute) bool { return r.Database == p.Name })
	})
}
