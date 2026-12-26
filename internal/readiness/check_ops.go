package readiness

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgfort/internal/doctor"
	"github.com/nos486/pgfort/internal/spec"
)

const (
	diskFull            = 0.85 // NodeDiskUsage
	driftMaxAge         = time.Hour
	controllerBackupAge = 48 * time.Hour
)

func init() {
	Register(
		Check{
			ID: "monitoring.delivery", Area: AreaMonitoring, Level: Important,
			Title: "Alerts reach a person",
			Why:   "The system notices problems by itself, but if it cannot tell anybody, you hear about them from your users.",
			Fix:   Fix{Page: "monitoring", Tab: "Alert settings", How: "Enter a webhook, e-mail addresses or a messenger bot, save, and send a test alert."},
			Eval: func(e *Evidence) Result {
				m := e.Cluster.Monitoring
				switch {
				case m.WebhookURL != "" && m.SendsEmail():
					return pass("Alerts are sent to a webhook and by e-mail.")
				case m.WebhookURL != "":
					return pass("Alerts are sent to a webhook.")
				case m.SendsEmail():
					return pass("Alerts are sent by e-mail.")
				case m.HasReceiver():
					return pass("Alerts are sent to a messenger bot.")
				}
				return fail("Alerts are not sent to anybody.")
			},
		},
		Check{
			ID: "monitoring.critical", Area: AreaMonitoring, Level: Important,
			Title: "No critical alert is firing",
			Why:   "A critical alert means that something is broken, or will be soon.",
			Fix:   Fix{Page: "monitoring", How: "Open the alert. Its runbook has the steps to find and fix the cause."},
			Eval: func(e *Evidence) Result {
				a, ok := e.Alerts.Get()
				switch {
				case !ok:
					return unknown("the firing alerts (%s).", e.Alerts.Err())
				case a.Critical > 0:
					return fail("%s firing.", plural(a.Critical, "critical alert is", "critical alerts are"))
				case a.Controller > 0:
					return fail("%s firing about the controller, which watches this cluster.", plural(a.Controller, "critical alert is", "critical alerts are"))
				case a.Broken > 0:
					return unknown("every alert, because %s not running.", plural(a.Broken, "alert rule is", "alert rules are"))
				case a.Firing > 0:
					return pass("No critical alert; %s firing.", plural(a.Firing, "smaller one is", "smaller ones are"))
				}
				return pass("No alert is firing.")
			},
		},
		Check{
			ID: "capacity.disk", Area: AreaCapacity, Level: Important,
			Title: "Every disk has free space",
			Why:   "PostgreSQL stops when its disk is full, and backups stop when the backup disk is full.",
			Fix:   Fix{Page: "activity", Tab: "Activity and locks", How: "The WAL and disk section shows what fills the disk. Enlarge the disk, or compress and remove old data."},
			Eval:  disks,
		},
		Check{
			ID: "capacity.wal_disk", Area: AreaCapacity, Level: Important,
			Title: "The change log (WAL) is on its own disk",
			Why:   "A server that keeps the WAL on the data disk leaves the WAL disk unused, and its data disk fills up sooner than planned.",
			Fix:   Fix{Page: "activity", Tab: "Activity and locks", How: "Choose the server, and use \"Move WAL to its disk\" in the WAL and disk section. The server restarts, so switch over first when it is the primary."},
			Eval:  walDisk,
		},
		Check{
			ID: "capacity.conversions", Area: AreaCapacity, Level: Important,
			Title: "No table conversion was left unfinished",
			Why:   "While a conversion to or from a hypertable is open, every change to the table is also written to a log that only grows, and the half-made copy takes space.",
			Fix:   Fix{Page: "browser", How: "Open the table's menu there, choose the conversion again, and continue or cancel it."},
			Eval: func(e *Evidence) Result {
				l, ok := e.Conversions.Get()
				switch {
				case !ok:
					return unknown("the table conversions (%s).", e.Conversions.Err())
				case len(l) > 0:
					return fail("Not finished: %s.", list(l, 4))
				}
				return pass("No conversion waits to be continued.")
			},
		},
		Check{
			ID: "capacity.hardware", Area: AreaCapacity, Level: Important,
			Title: "The servers are big enough for their work",
			Why:   "A server below the minimum becomes slow under load, or runs out of memory and restarts.",
			Fix:   Fix{Page: "nodes", Tab: "Servers", How: "Give the server more CPU or memory, or replace it with a bigger one."},
			Eval:  hardware,
		},
		Check{
			ID: "capacity.tuning", Area: AreaCapacity, Level: Advice,
			Title: "The settings fit the servers",
			Why:   "Settings made for other hardware waste memory, or run out of it on a busy day.",
			Fix:   Fix{Page: "config", Tab: "All parameters", How: "Open the suggestions there and take the ones you agree with into a change."},
			Eval: func(e *Evidence) Result {
				l, ok := e.Tuning.Get()
				if !ok {
					return unknown("the tuning suggestions (%s).", e.Tuning.Err())
				}
				n := 0
				for _, s := range l {
					if s.Level == "warning" {
						n++
					}
				}
				if n > 0 {
					return fail("%s about the hardware or the load.", plural(n, "warning", "warnings"))
				}
				return pass("No warning about the hardware or the load.")
			},
		},
		Check{
			ID: "config.profile", Area: AreaConfig, Level: Important,
			Title: "The cluster is set up for production",
			Why:   "A lab cluster skips the safety rules, and a cluster marked non-production lets one person alone start a failover drill.",
			Fix:   Fix{Page: "config", Tab: "Templates", How: inClusterFile("profile to standard or production and remove chaos.non_production")},
			Eval: func(e *Evidence) Result {
				switch {
				case e.Cluster.Profile == spec.ProfileLab:
					return fail("It is set up as a lab cluster.")
				case e.Cluster.Chaos.NonProduction:
					return fail("It is marked as non-production.")
				}
				return pass("Profile: %s.", e.Cluster.Profile)
			},
		},
		Check{
			ID: "config.applied", Area: AreaConfig, Level: Important,
			Title: "The saved configuration is running",
			Why:   "If the servers run something else than what is saved, a restart or a new server can change the behaviour by surprise.",
			Fix:   Fix{Page: "overview", How: "Press Apply version. Jobs and versions shows why the last rollout stopped, if it did."},
			Eval: func(e *Evidence) Result {
				r, ok := e.Rollout.Get()
				switch {
				case !ok:
					return unknown("the rollouts (%s).", e.Rollout.Err())
				case r.Applied == 0:
					return unknown("no successful rollout of this cluster is recorded.")
				case !r.LastOK:
					return fail("The last rollout failed.")
				case r.Applied < e.Version:
					return fail("Version %d is saved, but the servers run version %d.", e.Version, r.Applied)
				}
				return pass("Version %d is saved and running.", e.Version)
			},
		},
		Check{
			ID: "config.drift", Area: AreaConfig, Level: Important,
			Title: "Nobody changed the servers by hand",
			Why:   "A change made directly on a server is lost at the next rollout, and the other servers do not have it.",
			Fix:   Fix{Page: "config", Tab: "Drift", How: "Press Check now, then revert each difference or adopt it into the configuration."},
			Eval:  drift,
		},
		Check{
			ID: "config.restart", Area: AreaConfig, Level: Advice,
			Title: "No setting waits for a restart",
			Why:   "Some settings only work after a restart. Until then the server runs with the old value, and an unplanned restart changes it at a bad time.",
			Fix:   Fix{Page: "overview", How: "Press Rolling restart, or Restart in window to wait for the maintenance window."},
			Eval: func(e *Evidence) Result {
				cl, ok := e.Patroni.Get()
				if !ok {
					return unknown("the state of the database servers (%s).", e.Patroni.Err())
				}
				var l []string
				for _, m := range cl.Members {
					if m.PendingRestart {
						l = append(l, m.Name)
					}
				}
				if len(l) > 0 {
					return fail("Waiting for a restart: %s.", strings.Join(l, ", "))
				}
				return pass("No server waits for a restart.")
			},
		},
		Check{
			ID: "security.certificates", Area: AreaSecurity, Level: Important,
			Title: "No certificate expires soon",
			Why:   "The servers trust each other through certificates. When one expires, replication, backups or connections stop.",
			Fix:   Fix{Page: "security", How: "Press Re-issue expiring. It renews one server at a time."},
			Eval:  certificates,
		},
		Check{
			ID: "security.encrypted_connections", Area: AreaSecurity, Level: Important,
			Title: "Connections are encrypted and need a strong password check",
			Why:   "Without encryption, anybody on the network can read the data. The old md5 check is easy to break.",
			Fix:   Fix{Page: "nodes", Tab: "Components", How: "Under pg_hba, change the rule to hostssl and scram-sha-256 and press Save and apply."},
			Eval: func(e *Evidence) Result {
				var l []string
				for _, r := range e.Cluster.HBARules() {
					if r.Method == "reject" || r.Type == "local" {
						continue
					}
					if r.Type != "hostssl" && r.Type != "hostgssenc" || slices.Contains([]string{"md5", "trust", "password"}, r.Method) {
						l = append(l, strings.Join(strings.Fields(r.Text), " "))
					}
				}
				if len(l) > 0 {
					return fail("%s an unencrypted connection or a weak password check: %s.", plural(len(l), "access rule allows", "access rules allow"), strings.Join(l, "; "))
				}
				return pass("Every network connection needs encryption and a strong password check.")
			},
		},
		Check{
			ID: "controller.backup", Area: AreaController, Level: Important,
			Title: "This controller is backed up",
			Why:   "The controller keeps the configuration, passwords and certificates of every cluster. The databases run without it, but you cannot manage or repair them.",
			Fix:   Fix{Page: "overview", How: "This is set on the controller host, not on this cluster: create a recovery key, start the controller with it and run pgfort backup-controller once. The controller recovery guide has the steps."},
			Eval:  controllerBackup,
		},
	)
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func disks(e *Evidence) Result {
	var full, unread []string
	worst := 0.0
	for _, s := range e.Cluster.Servers {
		st, ok := e.Disks[s.Name].Get()
		if !ok || st == nil || len(st.Paths) == 0 {
			unread = append(unread, s.Name)
			continue
		}
		top := slices.MaxFunc(st.Paths, func(a, b FSUsage) int {
			switch x, y := max(a.UsedRatio, a.InodesUsedRatio), max(b.UsedRatio, b.InodesUsedRatio); {
			case x < y:
				return -1
			case x > y:
				return 1
			}
			return 0
		})
		used := max(top.UsedRatio, top.InodesUsedRatio)
		worst = max(worst, used)
		if used >= diskFull {
			full = append(full, fmt.Sprintf("%s (%s, %.0f%% used)", s.Name, top.Path, 100*used))
		}
	}
	switch {
	case len(full) > 0:
		return fail("Almost full: %s.", strings.Join(full, ", "))
	case len(unread) > 0:
		return unknown("the disks of %s.", strings.Join(unread, ", "))
	}
	return pass("The fullest disk is %.0f%% used.", 100*worst)
}

func walDisk(e *Evidence) Result {
	var wrong, unread []string
	separate := false
	for _, s := range e.Cluster.With(spec.RoleDB) {
		st, ok := e.Disks[s.Name].Get()
		switch {
		case !ok || st == nil || st.WAL == nil:
			unread = append(unread, s.Name)
		case st.WAL.OtherDisk && st.WAL.InData:
			wrong = append(wrong, s.Name)
		case st.WAL.OtherDisk:
			separate = true
		}
	}
	switch {
	case len(wrong) > 0:
		return fail("On the data disk: %s.", strings.Join(wrong, ", "))
	case len(unread) > 0:
		return unknown("where %s keep the WAL.", strings.Join(unread, ", "))
	case separate:
		return pass("Every database server writes its WAL to the WAL disk.")
	}
	return pass("There is no separate WAL disk, so the WAL and the data share one.")
}

func hardware(e *Evidence) Result {
	var small, unread []string
	for _, s := range e.Cluster.Servers {
		f, ok := e.Facts[s.Name].Get()
		if !ok || f.CPUs == 0 || f.MemTotalMB == 0 {
			unread = append(unread, s.Name)
			continue
		}
		if why := doctor.TooSmall(s.Roles, f.CPUs, f.MemTotalMB); why != "" {
			small = append(small, s.Name+" ("+why+")")
		}
	}
	switch {
	case len(small) > 0:
		return fail("Too small: %s.", strings.Join(small, ", "))
	case len(unread) > 0:
		return unknown("the size of %s.", strings.Join(unread, ", "))
	}
	return pass("Every server has at least the CPU and memory its roles need.")
}

func drift(e *Evidence) Result {
	d, ok := e.Drift.Get()
	switch {
	case !ok:
		return unknown("the differences (%s).", e.Drift.Err())
	case d.Version != e.Version || e.Now.Sub(d.CheckedAt) > driftMaxAge:
		return unknown("the last comparison is out of date.")
	case len(d.Items) > 0:
		return fail("%s from the saved configuration.", plural(len(d.Items), "thing differs", "things differ"))
	case len(d.Errors) > 0:
		return unknown("%s could not be compared.", plural(len(d.Errors), "part", "parts"))
	}
	return pass("The servers match the saved configuration.")
}

func certificates(e *Evidence) Result {
	var soon, unread []string
	least := -1
	nodes := []string{InternalCA}
	for _, s := range e.Cluster.Servers {
		nodes = append(nodes, s.Name)
	}
	for _, n := range nodes {
		l, ok := e.Certs[n].Get()
		if !ok || len(l) == 0 {
			unread = append(unread, n)
			continue
		}
		for _, c := range l {
			if least < 0 || c.DaysLeft < least {
				least = max(c.DaysLeft, 0)
			}
			if c.OK {
				continue
			}
			when := fmt.Sprintf("%d days left", c.DaysLeft)
			if c.DaysLeft <= 0 {
				when = "expired or expires today"
			}
			soon = append(soon, strings.TrimSpace(n+" "+c.Path)+" ("+when+")")
		}
	}
	switch {
	case len(soon) > 0:
		return fail("%s", list(soon, 4)+".")
	case len(unread) > 0:
		return unknown("the certificates of %s.", strings.Join(unread, ", "))
	}
	return pass("The first certificate expires in %d days.", least)
}

// list joins the first n entries and counts the rest.
func list(l []string, n int) string {
	if len(l) <= n {
		return strings.Join(l, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(l[:n], ", "), len(l)-n)
}

func controllerBackup(e *Evidence) Result {
	b, ok := e.ControllerBackup.Get()
	switch {
	case !ok:
		return unknown("the controller's backup (%s).", e.ControllerBackup.Err())
	case !b.Configured:
		return fail("The controller has no backup of its own.")
	case b.Error != "":
		return fail("The last backup of the controller failed.")
	case b.Last.IsZero():
		return fail("The controller was never backed up.")
	case e.Now.Sub(b.Last) > controllerBackupAge:
		return fail("The last backup of the controller was %s.", ago(e.Now, b.Last))
	case b.Copies < 0:
		return unknown("whether the controller's backup was copied to other servers; the controller restarted after it.")
	case b.Copies == 0:
		return fail("The controller's backup is only on the controller itself.")
	}
	return pass("The controller was backed up %s, with %s on other servers.", ago(e.Now, b.Last), plural(b.Copies, "copy", "copies"))
}
