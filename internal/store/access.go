package store

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Access per cluster (plan §14): next to the role that holds on every
// cluster, a user can have a role on single clusters. Rows from the panel
// and rows from LDAP groups are kept apart, so a sign-in only replaces what
// the directory gave.

// Sources of a cluster role.
const (
	AccessManual = "local"
	AccessLDAP   = "ldap"
)

const accessSchema = `
CREATE TABLE IF NOT EXISTS cluster_access (
  user    TEXT NOT NULL,
  cluster TEXT NOT NULL,
  source  TEXT NOT NULL,
  role    TEXT NOT NULL,
  PRIMARY KEY (user, cluster, source)
);
`

// clusterAccess reads the rows of one user ("" for all): user -> source -> cluster -> role.
func (s *Store) clusterAccess(ctx context.Context, user string) (map[string]map[string]map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT user,source,cluster,role FROM cluster_access WHERE (?='' OR user=?)`, user, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]map[string]string{}
	for rows.Next() {
		var u, src, c, role string
		if err := rows.Scan(&u, &src, &c, &role); err != nil {
			return nil, err
		}
		if out[u] == nil {
			out[u] = map[string]map[string]string{}
		}
		if out[u][src] == nil {
			out[u][src] = map[string]string{}
		}
		out[u][src][c] = role
	}
	return out, rows.Err()
}

// addAccess fills the cluster roles of users.
func (s *Store) addAccess(ctx context.Context, one string, users []User) error {
	acc, err := s.clusterAccess(ctx, one)
	if err != nil {
		return err
	}
	for i := range users {
		a := acc[users[i].Name]
		users[i].Clusters, users[i].LDAPClusters = a[AccessManual], a[AccessLDAP]
		if users[i].Clusters == nil {
			users[i].Clusters = map[string]string{}
		}
	}
	return nil
}

// setAccess makes the rows of one user and source equal to want and audits
// each change under the cluster's name.
func setAccess(ctx context.Context, q execQuerier, user, source string, have, want map[string]string, actor string) error {
	for _, c := range slices.Sorted(maps.Keys(have)) {
		if _, ok := want[c]; ok {
			continue
		}
		if _, err := q.ExecContext(ctx, `DELETE FROM cluster_access WHERE user=? AND cluster=? AND source=?`, user, c, source); err != nil {
			return err
		}
		if err := appendAudit(ctx, q, actor, "access.remove", c, fmt.Sprintf("user=%s role=%s source=%s", user, have[c], source)); err != nil {
			return err
		}
	}
	for _, c := range slices.Sorted(maps.Keys(want)) {
		if have[c] == want[c] {
			continue
		}
		if _, err := q.ExecContext(ctx, `INSERT INTO cluster_access(user,cluster,source,role) VALUES(?,?,?,?)
			ON CONFLICT(user,cluster,source) DO UPDATE SET role=excluded.role`, user, c, source, want[c]); err != nil {
			return err
		}
		if err := appendAudit(ctx, q, actor, "access.set", c, fmt.Sprintf("user=%s role=%s source=%s", user, want[c], source)); err != nil {
			return err
		}
	}
	return nil
}

// SetLDAPAccess replaces the cluster roles a user has from the directory.
func (s *Store) SetLDAPAccess(ctx context.Context, user string, want map[string]string, actor string) error {
	acc, err := s.clusterAccess(ctx, user)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := setAccess(ctx, tx, user, AccessLDAP, acc[user][AccessLDAP], want, actor); err != nil {
		return err
	}
	return tx.Commit()
}

// SetClusterRole sets one user's role on one cluster ("" removes it).
func (s *Store) SetClusterRole(ctx context.Context, user, cluster, role, actor string) error {
	u, err := s.GetUser(ctx, user)
	if err != nil {
		return err
	}
	have, want := map[string]string{}, map[string]string{}
	if r, ok := u.Clusters[cluster]; ok {
		have[cluster] = r
	}
	if role != "" {
		want[cluster] = role
	} else if len(have) == 0 {
		return ErrNotFound
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := setAccess(ctx, tx, user, AccessManual, have, want, actor); err != nil {
		return err
	}
	return tx.Commit()
}

// globalActions are audit actions that never belong to a cluster, even when
// their target happens to be spelled like one.
var globalActions = []string{"login", "login.%", "token.%", "session.revoke", "user.put", "user.delete", "user.totp.%",
	"template.%", "ldap.%", "setting.%", "registry.%", "controller.%", "bundle.%", "image.%", "gitops.%"}

// clusterCond selects the audit entries that belong to the clusters: their
// name as the target, "cluster/object" for the actions that write it that
// way, the path of a held request, and the decision on it.
func clusterCond(clusters []string) (string, []any) {
	if len(clusters) == 0 {
		return "0", nil
	}
	var own, paths []string
	var ownArgs, pathArgs []any
	for _, c := range clusters {
		e := likeEscape(c)
		own = append(own, `target = ?`, `((action = 'user.password' OR action LIKE 'secret.rotate%') AND target LIKE ? ESCAPE '\')`)
		ownArgs = append(ownArgs, c, e+"/%")
		paths = append(paths, `PATH = ?`, `PATH LIKE ? ESCAPE '\'`, `PATH LIKE ? ESCAPE '\'`)
		p, ep := "/api/v1/clusters/"+c, "/api/v1/clusters/"+e
		pathArgs = append(pathArgs, p, ep+"/%", ep+"?%")
	}
	path := "(" + strings.Join(paths, " OR ") + ")"
	args := ownArgs
	var not []string
	for _, a := range globalActions {
		not = append(not, `action NOT LIKE ?`)
		args = append(args, a)
	}
	args = append(append(args, pathArgs...), pathArgs...)
	return `(((` + strings.Join(own, " OR ") + `) AND ` + strings.Join(not, " AND ") + `)
		OR (action LIKE 'approval.%' AND (` + strings.ReplaceAll(path, "PATH", `substr(target, instr(target,' ')+1)`) +
		` OR target IN (SELECT id FROM approvals WHERE ` + strings.ReplaceAll(path, "PATH", "path") + `))))`, args
}
