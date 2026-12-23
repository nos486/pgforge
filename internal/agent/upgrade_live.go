package agent

import (
	"context"
	"fmt"
	"strings"
)

// UpgradeProblem is something on the running primary that pg_upgrade does not
// accept or does not take along.
type UpgradeProblem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Fix     string `json:"fix,omitempty"`
	Warning bool   `json:"warning,omitempty"` // it goes on, with this loss
}

// UpgradePosition is how far the data of a server is.
type UpgradePosition struct {
	Major   int  `json:"major"` // of the data directory
	Running bool `json:"running"`
	// Replayed is where a running replica is, Checkpoint the last checkpoint of
	// a stopped server.
	Replayed   string `json:"replayed,omitempty"`
	Checkpoint string `json:"checkpoint,omitempty"`
	State      string `json:"state,omitempty"` // of a stopped server, as pg_controldata says it
}

func (u *Upgrade) psql(ctx context.Context, q string) ([]string, error) {
	out, err := u.B.X.Exec(ctx, "docker", "exec", "-u", "postgres", "-e", "PGOPTIONS=-c search_path=pg_catalog", "postgres", "psql", "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", q)
	if err != nil {
		return nil, err
	}
	var l []string
	for _, s := range strings.Split(out, "\n") {
		if s = strings.TrimSpace(s); s != "" {
			l = append(l, s)
		}
	}
	return l, nil
}

// Live looks for what the rehearsal cannot see, because it is not in a
// restored backup or is younger than it.
func (u *Upgrade) Live(ctx context.Context, oldMajor int) ([]UpgradeProblem, error) {
	out := []UpgradeProblem{}
	dbs, err := u.psql(ctx, "SELECT datname FROM pg_database WHERE NOT datallowconn AND datname <> 'template0' ORDER BY 1")
	if err != nil {
		return nil, err
	}
	for _, d := range dbs {
		out = append(out, UpgradeProblem{Code: "database.locked", Message: "the database " + d + " takes no connections (a restore or a move keeps the previous copy like this), and pg_upgrade refuses it",
			Fix: "drop it, or run ALTER DATABASE ... ALLOW_CONNECTIONS true"})
	}
	xacts, err := u.psql(ctx, "SELECT gid || ' in ' || database FROM pg_prepared_xacts ORDER BY 1")
	if err != nil {
		return nil, err
	}
	for _, x := range xacts {
		out = append(out, UpgradeProblem{Code: "prepared.transaction", Message: "the prepared transaction " + x + " is open, and pg_upgrade refuses it", Fix: "run COMMIT PREPARED or ROLLBACK PREPARED"})
	}
	slots, err := u.psql(ctx, "SELECT slot_name || '|' || active || '|' || coalesce(wal_status, '') FROM pg_replication_slots WHERE slot_type = 'logical' AND NOT temporary ORDER BY 1")
	if err != nil {
		return nil, err
	}
	for _, s := range slots {
		f := strings.SplitN(s, "|", 3)
		switch {
		case len(f) < 3:
		case oldMajor < 17:
			out = append(out, UpgradeProblem{Code: "logical.slot", Warning: true, Message: "the logical replication slot " + f[0] + " is lost: pg_upgrade keeps slots only from PostgreSQL 17 on",
				Fix: "create it again after the upgrade and copy the data of its subscriber again"})
		case f[1] != "true" && f[1] != "t" || f[2] == "lost":
			out = append(out, UpgradeProblem{Code: "logical.slot", Message: "nothing reads the logical replication slot " + f[0] + ", and pg_upgrade refuses a slot with changes that were not read",
				Fix: "start its subscriber, or drop the slot"})
		}
	}
	return out, nil
}

// Position reads how far this server's data is: a running one is asked, of a
// stopped one the control file is read with the program of its major.
func (u *Upgrade) Position(ctx context.Context, q UpgradeRequest) (*UpgradePosition, error) {
	major, err := u.dataMajor()
	if err != nil {
		return nil, fmt.Errorf("the data directory cannot be read: %w", err)
	}
	p := &UpgradePosition{Major: major}
	if (&PITR{B: u.B}).postgresDown(ctx) != nil {
		p.Running = true
		l, err := u.psql(ctx, "SELECT coalesce(pg_last_wal_replay_lsn()::text, '') WHERE pg_is_in_recovery()")
		if err == nil && len(l) > 0 {
			p.Replayed = l[0]
		}
		return p, err
	}
	if q.Image == "" || major != q.OldMajor {
		return p, nil
	}
	if err := q.validate(false); err != nil {
		return nil, err
	}
	out, err := u.B.X.Exec(ctx, "docker", "run", "--rm", "--network", "none", "--user", "999:999", "-e", "LC_ALL=C",
		"-v", u.B.path(pgDataHost)+":/data:ro", q.Image, bin(major)+"/pg_controldata", "/data")
	if err != nil {
		return nil, err
	}
	for _, l := range strings.Split(out, "\n") {
		k, v, _ := strings.Cut(l, ":")
		switch strings.TrimSpace(k) {
		case "Latest checkpoint location":
			p.Checkpoint = strings.TrimSpace(v)
		case "Database cluster state":
			p.State = strings.TrimSpace(v)
		}
	}
	if p.Checkpoint == "" {
		return nil, fmt.Errorf("pg_controldata does not say where the last checkpoint is: %s", tail(out, 300))
	}
	return p, nil
}
