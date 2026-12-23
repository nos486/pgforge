package render

import (
	"fmt"
	"slices"

	"github.com/nos486/pgforge/internal/spec"
)

// EntryFrom are the load balancers whose shared address connects to this
// cluster's VIP: another cluster's, or its own.
func (d data) EntryFrom() []string {
	if d.C.Entry.Enabled {
		return append(d.C.EntryAddresses(), d.C.Network.EntrySources...) // those are of its other DR site
	}
	return d.C.Network.EntrySources
}

// EntryHome is where the shared address finds this cluster's own databases.
func (d data) EntryHome() string {
	if e := d.C.Entry; e.OwnHost != "" {
		return fmt.Sprintf("host=%s port=%d", e.OwnHost, e.OwnPort)
	}
	return fmt.Sprintf("host=%s port=%d", d.C.Network.VIP, d.P.RW)
}

// EntryOwn are the pool settings of this cluster's own databases that the
// shared address must follow, without those that have a route.
func (d data) EntryOwn() []spec.PgBouncerDB {
	return slices.DeleteFunc(slices.Clone(d.C.PgBouncer.Databases), func(p spec.PgBouncerDB) bool {
		return slices.ContainsFunc(d.C.Entry.Routes, func(r spec.EntryRoute) bool { return r.Database == p.Name })
	})
}
