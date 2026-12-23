package readiness

import "strings"

func init() {
	Register(Check{
		ID: "config.maintenance_window", Area: AreaConfig, Level: Important,
		Title: "The cluster has a maintenance window",
		Why:   "Certificates are renewed automatically inside a maintenance window, months before they expire, and restarts scheduled for later wait for one. Without a window the renewal waits until two weeks before the certificates expire and then runs at any hour, with no time left if something is in its way.",
		Fix:   Fix{Page: "overview", How: "Press Set window under the Members table and enter a weekly quiet time, for example sat 03:00-05:00 in the cluster's time zone."},
		Eval: func(e *Evidence) Result {
			if w := e.Cluster.Maintenance.Windows; len(w) > 0 {
				return pass("Maintenance window (%s): %s.", e.Cluster.Timezone, strings.Join(w, "; "))
			}
			return fail("No maintenance window: certificates are renewed only in their last two weeks, at any hour.")
		},
	})
}
