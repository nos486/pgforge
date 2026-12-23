package controller

import (
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Public API (plan §17 item 7): an OpenAPI 3.1 document for every route,
// kept next to the routes. Path parameters, the permission of each route
// (routePerms), the four-eyes rule (fourEyesRules), the reason and If-Match
// headers and the error answers are derived; routeDocs only adds what a
// person has to say. TestOpenAPICoversRoutes fails when a registered route
// has no entry here, so a new route is documented in the same change.

// routeDoc describes one route.
type routeDoc struct {
	Tag     string
	Summary string
	Desc    string
	Query   []string // "name: description"; "name!: ..." marks it required
	Body    string   // request body description; "" means none
	In      any      // request body schema (a Go value), optional
	YAML    bool     // the body is a cluster spec in YAML (or JSON)
	Out     any      // 200 response schema (a Go value), optional
	Reason  bool     // X-PGForge-Reason is required
	IfMatch bool     // If-Match: <base version> is required
	Job     bool     // answers {job, version}; follow GET /api/v1/jobs/{id}
	DryRun  bool     // accepts ?dry_run=1
	Public  bool     // no bearer value needed
	Text    string   // non-JSON response media type
}

// jobRef is the answer of a route that starts a job.
type jobRef struct {
	Job     string `json:"job"`
	Version int    `json:"version,omitempty"`
}

var routeDocs = map[string]routeDoc{
	// Access.
	"POST /api/v1/login": {Tag: "access", Summary: "Sign in", Public: true,
		Desc: "Returns a session bearer value. Answers 401 with `totp_required: true` when a TOTP code is needed, 429 while the account is locked.",
		Body: "`{user, password, code?}`"},
	"GET /api/v1/me":                     {Tag: "access", Summary: "The caller: user, role, permissions, four-eyes state"},
	"POST /api/v1/logout":                {Tag: "access", Summary: "End the own session"},
	"POST /api/v1/me/password":           {Tag: "access", Summary: "Change the own password", Body: "`{current, new}` (12 characters at least)"},
	"POST /api/v1/me/totp":               {Tag: "access", Summary: "Start TOTP enrollment; the secret and otpauth URI are shown once"},
	"POST /api/v1/me/totp/confirm":       {Tag: "access", Summary: "Turn TOTP on with a code", Body: "`{code}`"},
	"GET /api/v1/me/sessions":            {Tag: "access", Summary: "Own sessions and API tokens"},
	"POST /api/v1/me/tokens":             {Tag: "access", Summary: "Create an API token (shown once)", Body: "`{name, days}` (365 days at most)"},
	"DELETE /api/v1/me/sessions/{id}":    {Tag: "access", Summary: "Revoke an own session or token"},
	"GET /api/v1/clusters/{name}/access": {Tag: "access", Summary: "Everyone who can reach a cluster, with the role on it and on all clusters", Out: []ClusterAccess{}},
	"PUT /api/v1/clusters/{name}/access/{user}": {Tag: "access", Summary: "Give a panel user a role on one cluster", Body: "`{role}`: viewer, auditor, operator, dba or admin",
		Desc: "An admin of the cluster can do this. Roles on all clusters and on other clusters do not change."},
	"DELETE /api/v1/clusters/{name}/access/{user}": {Tag: "access", Summary: "Take a user's role on one cluster away"},
	"GET /api/v1/users":                            {Tag: "access", Summary: "Every panel user", Out: []store.User{}},
	"PUT /api/v1/users/{user}":                     {Tag: "access", Summary: "Create or change a user", Body: "`{role, password?, disabled?, clusters?}`; `role` holds on all clusters (`none` for a user of single clusters), `clusters` maps cluster names to roles and replaces the list when given; disabling ends the user's sessions"},
	"DELETE /api/v1/users/{user}":                  {Tag: "access", Summary: "Delete a user"},
	"POST /api/v1/users/{user}/reset-totp":         {Tag: "access", Summary: "Turn a user's TOTP off"},
	"GET /api/v1/sessions":                         {Tag: "access", Summary: "Every session and token"},
	"DELETE /api/v1/sessions/{id}":                 {Tag: "access", Summary: "Revoke any session or token"},
	"GET /api/v1/settings/{setting}":               {Tag: "access", Summary: "Read a setting (`ldap`, `bootstrap_token_disabled`); write-only secrets are left out"},
	"PUT /api/v1/settings/{setting}":               {Tag: "access", Summary: "Change a setting", Body: "`ldap`: the LDAP configuration; `bootstrap_token_disabled`: `{\"value\": \"true\"}`"},
	"POST /api/v1/settings/ldap/test":              {Tag: "access", Summary: "Test the LDAP connection, or a user's role, without saving", Body: "the LDAP configuration and optionally `{user, password}`"},
	"GET /api/v1/approvals": {Tag: "approvals", Summary: "Requests held for a second approver", Query: []string{"status: pending | approved | rejected | ..."},
		Out: []store.Approval{}},
	"GET /api/v1/approvals/{id}":          {Tag: "approvals", Summary: "One held request with its stored body", Out: store.Approval{}},
	"DELETE /api/v1/approvals/{id}":       {Tag: "approvals", Summary: "Withdraw a held request (the requester or an admin)"},
	"POST /api/v1/approvals/{id}/approve": {Tag: "approvals", Summary: "Approve and run a held request in the requester's name (another user than the requester)"},
	"POST /api/v1/approvals/{id}/reject":  {Tag: "approvals", Summary: "Reject a held request", Body: "`{note}`"},

	// Specs, desired state and rollout.
	"GET /api/v1/compat":    {Tag: "specs", Summary: "The compatibility matrix (compat.yaml)"},
	"POST /api/v1/validate": {Tag: "specs", Summary: "Check a spec: topology rules, parameters, memory bar", YAML: true, Out: ValidationReport{}},
	"POST /api/v1/preview": {Tag: "specs", Summary: "Wizard review: validation, spec with defaults, YAML, rendered files per node, DCS patch and ports; nothing is stored",
		YAML: true, Query: []string{"content: 1 includes the rendered file contents (without secrets)"}},
	"POST /api/v1/setup/probe": {Tag: "specs", Summary: "First setup: look at servers over SSH (OS, CPUs, RAM, network, prerequisites); nothing changes on them",
		Body: "`{servers: [ip], ssh: {user, port?, key?, password?}}`; the login is used for this call only and never stored"},
	"POST /api/v1/setup/propose": {Tag: "specs", Summary: "First setup: propose roles, network and parameters for probed servers; nothing is stored",
		In: SetupRequest{}, Body: "the probed servers, the cluster name and the VIP"},
	"POST /api/v1/setup/install": {Tag: "specs", Summary: "First setup: store the cluster, bootstrap every server over SSH and roll the first version out", Job: true,
		Body: "`{yaml, ssh: {user, port?, key?, password?}, host_keys: {ip: fingerprint}, force?}`",
		Desc: "Sending the same request again after a failure continues the setup; servers whose agent already answers are skipped."},
	"GET /api/v1/tune":                   {Tag: "specs", Summary: "RAM-based starting values and the worst-case memory estimate", Query: []string{"ram_mb!: RAM of the smallest promotable DB node"}},
	"GET /api/v1/catalog/{major}":        {Tag: "specs", Summary: "Parameter catalog of a PostgreSQL major", Query: []string{"q: search names and descriptions"}},
	"POST /api/v1/catalog/{major}/check": {Tag: "specs", Summary: "Check one value against the catalog", Body: "`{name, value}`"},
	"GET /api/v1/clusters":               {Tag: "clusters", Summary: "Every cluster with its current version", Out: []store.ClusterRow{}},
	"GET /api/v1/clusters/{name}":        {Tag: "clusters", Summary: "The stored desired state (YAML and parsed)"},
	"PUT /api/v1/clusters/{name}": {Tag: "clusters", Summary: "Store a new desired-state version", YAML: true, Reason: true, IfMatch: true,
		Desc: "`If-Match` is the base version (0 creates). A blocked spec answers 422 with the validation report; a stale base answers 409."},
	"GET /api/v1/clusters/{name}/remove": {Tag: "clusters", Summary: "What a removal of the cluster from PGForge finds: who still needs it, whether it runs, and what stays behind", Out: ClusterRemoval{},
		Desc: "Asks every server of the cluster, which takes up to 15 seconds when some do not answer. Changes nothing."},
	"POST /api/v1/clusters/{name}/remove": {Tag: "clusters", Summary: "Stop managing a cluster: its name and servers are free again, no server and no backup is touched", In: removeBody{}, Reason: true,
		Desc: "Refused with 409 and `blockers` while an operation, a move, a DR pair, a shared address or a GitOps file uses the cluster, and with `running: true` when it may run and `accept_running` is not set. Settings, versions and secrets are kept in a record, see `GET /api/v1/removed-clusters`."},
	"GET /api/v1/removed-clusters":                 {Tag: "clusters", Summary: "Clusters that were removed from PGForge", Out: []RemovedView{}},
	"POST /api/v1/removed-clusters/{id}/take-back": {Tag: "clusters", Summary: "Manage a removed cluster again, with the settings, versions and secrets it had", Reason: true},
	"GET /api/v1/clusters/{name}/history":          {Tag: "clusters", Summary: "Version history", Out: []store.Version{}},
	"GET /api/v1/clusters/{name}/plan": {Tag: "clusters", Summary: "Rendered files per node (hash, owner, mode, required secrets) and the Patroni DCS patch",
		Query: []string{"content: 1 includes the file contents (without secrets)"}},
	"GET /api/v1/clusters/{name}/diff": {Tag: "clusters", Summary: "Rendered-file diff between two versions with the rollout action of each file",
		Query: []string{"from: older version (default: to - 1)", "to: newer version (default: current)"}},
	"GET /api/v1/clusters/{name}/export": {Tag: "clusters", Summary: "The stored desired state as cluster.yaml (no secrets)", Text: "application/yaml",
		Query: []string{"version: an older version"}},
	"POST /api/v1/clusters/{name}/apply": {Tag: "rollout", Summary: "Roll a stored version out through the agents", Reason: true, Job: true,
		Query: []string{"version: the version to roll out (default: current)", "dry_run: 1 answers what happens to the servers of the cluster (steps) and changes nothing"}},
	"GET /api/v1/jobs/{id}": {Tag: "rollout", Summary: "Progress and result of a job", Out: Job{}},
	"GET /api/v1/clusters/{name}/jobs": {Tag: "rollout", Summary: "The operations of a cluster, newest first, without their steps", Out: []Job{},
		Query: []string{"limit: at most this many (default 50, at most 200)"}},
	"POST /api/v1/clusters/{name}/jobs/{job}/stop": {Tag: "rollout", Summary: "Stop a rollout or a change of servers at its next step", Reason: true,
		Desc: "Nothing is cut in the middle of a step. An Apply finishes what is left."},
	"POST /api/v1/clusters/{name}/config/plan": {Tag: "config", Summary: "Plan a parameter change set: diff, apply mode, restart order, problems",
		In: ChangeSet{}, Body: "a change set", Query: []string{"sandbox: 1 adds the sandbox check by PostgreSQL"}},
	"POST /api/v1/clusters/{name}/config/apply": {Tag: "config", Summary: "Store and apply a parameter change set", In: ChangeSet{}, Body: "a change set",
		Reason: true, IfMatch: true, Job: true,
		Query: []string{"restart: now runs the rolling restart; window schedules it in the next maintenance window", "sandbox: off skips the sandbox check"}},
	"POST /api/v1/clusters/{name}/restart": {Tag: "config", Summary: "Rolling restart of members with a pending restart", Reason: true, Job: true,
		Query: []string{"all: 1 restarts every member", "order: primary-first", "when: window schedules it"}},
	"GET /api/v1/clusters/{name}/scheduled":         {Tag: "config", Summary: "Maintenance windows and the operations waiting for them"},
	"DELETE /api/v1/clusters/{name}/scheduled/{id}": {Tag: "config", Summary: "Cancel a scheduled operation", Reason: true},
	"POST /api/v1/clusters/{name}/hba/simulate": {Tag: "config", Summary: "Which pg_hba line a connection hits",
		Body: "`{connection: {database, user, address, ssl}, extra_hba?: [...]}`"},
	"GET /api/v1/clusters/{name}/drift": {Tag: "config", Summary: "Last drift report", Query: []string{"refresh: 1 checks now"}},
	"POST /api/v1/clusters/{name}/drift/resolve": {Tag: "config", Summary: "Revert drifted items, or adopt their live values as a new version",
		Body: "`{action: revert | adopt, ids: [...]}`", Reason: true, Desc: "`adopt` needs `If-Match` with the base version."},
	"GET /api/v1/clusters/{name}/effective": {Tag: "config", Summary: "The value a session gets on each DB server and the layer it comes from",
		Query: []string{"name!: parameter", "database: database", "role: role"}},
	"GET /api/v1/clusters/{name}/tuning": {Tag: "config", Summary: "Memory, workers and connections of every DB server: cluster value, own value, final value, a recommended change set, and what a failover changes",
		Out: Tuning{}},
	"GET /api/v1/clusters/{name}/suggestions": {Tag: "config", Summary: "Auto-tune suggestions from live RAM and the primary's counters"},

	// Operations.
	"GET /api/v1/clusters/{name}/status": {Tag: "operations", Summary: "Live Patroni view: roles, state, lag, pending restarts"},
	"POST /api/v1/clusters/{name}/switchover": {Tag: "operations", Summary: "Switchover to a candidate or the best healthy replica", Reason: true,
		Query: []string{"candidate: member name"}},
	"POST /api/v1/clusters/{name}/members/{member}/restart":  {Tag: "operations", Summary: "Restart one member in place", Reason: true},
	"POST /api/v1/clusters/{name}/members/{member}/move-wal": {Tag: "operations", Summary: "Move pg_wal of a member from the data disk to the WAL disk; the member restarts", Reason: true},
	"POST /api/v1/clusters/{name}/members/{member}/reinit":   {Tag: "operations", Summary: "Rebuild a replica from the primary", Reason: true},
	"GET /api/v1/clusters/{name}/activity": {Tag: "operations", Summary: "pg_stat_activity, the lock tree and PgBouncer pools of one DB node",
		Query: []string{"node: DB server (default: the primary)"}},
	"POST /api/v1/clusters/{name}/activity/{pid}/{action}": {Tag: "operations", Summary: "Cancel the query of, or terminate, one client session (action: cancel | terminate)",
		Reason: true, Query: []string{"node: DB server (default: the primary)"}},
	"GET /api/v1/clusters/{name}/wal":         {Tag: "operations", Summary: "Why pg_wal is big on one DB node, with findings and fixes", Query: []string{"node: DB server (default: the primary)"}},
	"GET /api/v1/clusters/{name}/replication": {Tag: "operations", Summary: "WAL limit, replicas (how far behind, time left before their WAL is removed) and whether the limit fits every disk", Out: ReplicationView{}},
	"PUT /api/v1/clusters/{name}/replication": {Tag: "operations", Summary: "Change the WAL limit, slot retention, read lag, archive queue or weak_network marks", In: ReplicationChange{}, Body: "the fields to change",
		Reason: true, IfMatch: true, Job: true, Query: []string{"dry_run: 1 only checks the change against the live disks"}},
	"POST /api/v1/clusters/{name}/newer-version": {Tag: "clusters", Summary: "Take over the newer version of the cluster that its servers hold, after this controller came back from an older backup", Reason: true},
	"DELETE /api/v1/clusters/{name}/wal/reserve": {Tag: "operations", Summary: "Remove the WAL reserve file of a server (node), so that PostgreSQL on a full WAL disk can start", Reason: true, Query: []string{"node: DB server (required)"}},
	"GET /api/v1/clusters/{name}/diskguard":      {Tag: "operations", Summary: "Disk guard state of every agent"},
	"GET /api/v1/clusters/{name}/queries": {Tag: "operations", Summary: "Query insights from pg_stat_statements and pg_wait_sampling",
		Query: []string{"node: DB server (default: the primary)", "database: filter", "role: filter", "order: total | mean | calls | io | temp | rows", "limit: default 50, at most 500"}},
	"POST /api/v1/clusters/{name}/queries/reset": {Tag: "operations", Summary: "Reset statement statistics of everything, a database, a role or one statement",
		Body: "`{database?, role?, queryid?, wait_sampling?}`", Reason: true, Query: []string{"node: DB server (default: the primary)"}},
	"GET /api/v1/clusters/{name}/prometheus/{path...}": {Tag: "operations", Summary: "Read-only Prometheus API with this cluster's series only: query, query_range, series, labels, metadata and federate (Grafana data source, federation)"},
	"GET /api/v1/clusters/{name}/alerts":               {Tag: "operations", Summary: "Firing and pending alerts of a cluster"},
	"GET /api/v1/clusters/{name}/alerts/rules":         {Tag: "operations", Summary: "Every alert rule of a cluster with its threshold, and the cluster's own changes (monitoring.alerts)"},
	"GET /api/v1/clusters/{name}/logs": {Tag: "operations", Summary: "Search the central logs of a cluster (monitoring.loki), newest first",
		Query: []string{"service: a service such as postgres or haproxy", "node: a server of the cluster", "text: only lines with this text (upper and lower case are equal)",
			"problems: 1 for errors and warnings only", "minutes: how far back (default 60, at most 44640)", "end: RFC 3339 end of the time range (default now)", "limit: lines, at most 2000 (default 300)"}},
	"PUT /api/v1/clusters/{name}/logs/settings": {Tag: "operations", Summary: "Turn the central logs on or off and set their retention; the next Apply starts them",
		Body: "`{enabled, retention_days, ingestion_rate_mb}`", Reason: true},
	"GET /api/v1/clusters/{name}/alerts/settings": {Tag: "operations", Summary: "Where the alerts of a cluster are sent, and its changes to single rules (no passwords)"},
	"PUT /api/v1/clusters/{name}/alerts/settings": {Tag: "operations", Summary: "Store new alert settings and load them on the controller at once",
		Body: "`{webhook_url, smtp_smarthost, smtp_from, smtp_username, smtp_tls, email_to, telegram, alerts, smtp_password?, telegram_token?}`; an empty or missing password keeps the stored one", Reason: true},
	"POST /api/v1/clusters/{name}/alerts/test": {Tag: "operations", Summary: "Send a harmless test alert to the cluster's receivers, also from the servers that report a dead controller"},
	"GET /api/v1/clusters/{name}/silences":     {Tag: "operations", Summary: "Active silences of a cluster"},
	"POST /api/v1/clusters/{name}/silences": {Tag: "operations", Summary: "Do not send an alert for a while (it still shows in the panel)",
		Body: "`{alert, node?, minutes}`", Reason: true},
	"DELETE /api/v1/clusters/{name}/silences/{id}": {Tag: "operations", Summary: "End a silence"},
	"GET /api/v1/alerts":                           {Tag: "operations", Summary: "Firing and pending alerts of the clusters you can read; those of the controller need a role on all clusters"},
	"GET /api/v1/clusters/{name}/metrics": {Tag: "operations", Summary: "Panel charts from VictoriaMetrics with rollouts as annotations",
		Query: []string{"series: latency,tps,lag,temp_files,temp_bytes,checkpoints_req,checkpoints_timed", "from: unix seconds or RFC 3339", "to: unix seconds or RFC 3339", "step: resolution"}},
	"GET /api/v1/clusters/{name}/correlation":       {Tag: "operations", Summary: "Configuration rollouts with their before/after reports", Query: []string{"limit: number of rollouts"}},
	"GET /api/v1/clusters/{name}/correlation/{job}": {Tag: "operations", Summary: "The before/after report of one rollout"},

	// Backups and restore.
	"GET /api/v1/clusters/{name}/backups": {Tag: "backups", Summary: "Backup schedule state and pgbackrest info"},
	"GET /api/v1/clusters/{name}/backups/space": {Tag: "backups", Summary: "Estimate of the disk space the backup server needs for the data size, the schedule and the retention", Out: BackupSpace{},
		Query: []string{"data: data size to plan for, like 4TB (default: the size of the newest full backup)"}},
	"POST /api/v1/clusters/{name}/backups": {Tag: "backups", Summary: "Start a backup, check or restore test", Reason: true,
		Query: []string{"kind!: full | diff | incr | check | restore-test", "repo: 1, 2 or all, for a backup", "mode: auto | full | sample, for a restore test (default: the cluster's setting)"}},
	"GET /api/v1/clusters/{name}/pitr": {Tag: "backups", Summary: "Side instance state and in-place requests waiting for approval"},
	"POST /api/v1/clusters/{name}/pitr/check": {Tag: "backups", Summary: "Pre-check a restore target: covering backup set, restorable window, WAL gaps",
		Body: "`{type: time | name | lsn | latest, time?, name?, lsn?, set?}`"},
	"POST /api/v1/clusters/{name}/pitr/side": {Tag: "backups", Summary: "Restore into a side instance on the repository host (production untouched)",
		Body: "`{target, port?}`", Reason: true, Job: true},
	"DELETE /api/v1/clusters/{name}/pitr/side": {Tag: "backups", Summary: "Drop the side instance", Reason: true},
	"POST /api/v1/clusters/{name}/pitr/in-place": {Tag: "backups", Summary: "Request an in-place restore (waits up to 24 hours for its approval)",
		Body: "`{target, node, confirm, no_undo?}` (`confirm` repeats the cluster name; `no_undo` goes on when the state before can not be saved to the repository)", Reason: true},
	"POST /api/v1/clusters/{name}/pitr/in-place/{id}/approve": {Tag: "backups", Summary: "Approve and start an in-place restore: another person, or the requester with `confirm` when nobody else can approve",
		Body: "`{confirm?}`", Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/pitr/in-place/{id}/continue": {Tag: "backups", Summary: "Continue an approved in-place restore that stopped with an error", Reason: true, Job: true},
	"DELETE /api/v1/clusters/{name}/pitr/in-place/{id}":        {Tag: "backups", Summary: "Cancel an in-place restore request, or dismiss one that stopped with an error", Reason: true},
	"POST /api/v1/clusters/{name}/restore-points":              {Tag: "backups", Summary: "pg_create_restore_point on the primary and a WAL switch", Body: "`{name}`", Reason: true},

	// Membership.
	"GET /api/v1/clusters/{name}/nodes": {Tag: "membership", Summary: "Every server with its agent, Patroni member and etcd member"},
	"POST /api/v1/clusters/{name}/nodes": {Tag: "membership", Summary: "Add a bootstrapped node", Reason: true, Job: true, DryRun: true,
		Body: "`{server: {...}, nofailover_until_synced?, max_lag_bytes?}`"},
	"POST /api/v1/clusters/{name}/nodes/prepare": {Tag: "membership", Summary: "Prepare a machine over SSH (Docker, directories, certificate, agent) so that it can be added or take the place of a server; the cluster does not change and the login is never stored", Reason: true, Job: true,
		Body: "`{server: {...} | replace, ip?, ssh: {user, port?, key | password}, host_key, small?}`"},
	"DELETE /api/v1/clusters/{name}/nodes/{node}": {Tag: "membership", Summary: "Remove a node", Reason: true, Job: true, DryRun: true,
		Query: []string{"wipe: 1 also removes PostgreSQL data"}},
	"POST /api/v1/clusters/{name}/nodes/{node}/replace": {Tag: "membership", Summary: "Rebuild a failed node on a new machine", Body: "`{ip?}`",
		Reason: true, Job: true, DryRun: true},
	"PUT /api/v1/clusters/{name}/etcd": {Tag: "membership", Summary: "Change the etcd member set (3 or 5), one member at a time", Body: "`{members: [...]}`",
		Reason: true, Job: true, DryRun: true},

	// Database objects.
	"GET /api/v1/clusters/{name}/objects":       {Tag: "objects", Summary: "Declared users, databases and extensions compared with the primary"},
	"POST /api/v1/clusters/{name}/objects/sync": {Tag: "objects", Summary: "Create and align the declared objects on the primary", Reason: true},
	"POST /api/v1/clusters/{name}/objects/drop": {Tag: "objects", Summary: "Drop an object that is not in the spec", Reason: true,
		Body: "`{kind: user | database | extension, name, database?, cascade?, confirm}` (`confirm` repeats the name)"},
	"GET /api/v1/clusters/{name}/extensions": {Tag: "objects", Summary: "Extensions the cluster can use: where each comes from, the databases that have it, and what enabling it takes"},
	"POST /api/v1/clusters/{name}/extensions": {Tag: "objects", Summary: "Enable an extension in databases, whatever it takes",
		Desc: "Finds a package that is not in the image (uploads first, then the signed APT repositories), adds it to the PostgreSQL image, creates the extension in a throwaway server, rolls the image out, preloads the library with a rolling restart, and runs CREATE EXTENSION; steps that are not needed are left out. A dry run answers with the plan. Without databases the extension is only added to the image (a DR site).",
		In:   ExtensionRequest{}, Reason: true, Job: true, DryRun: true},
	"POST /api/v1/clusters/{name}/extensions/remove": {Tag: "objects", Summary: "Drop an extension from databases; purge also takes an added package out of the image",
		In: ExtensionRemoveRequest{}, Reason: true, Job: true},
	"GET /api/v1/clusters/{name}/extensions/search": {Tag: "objects", Summary: "Extension packages that can be added: uploads and the signed APT repositories",
		Query: []string{"q: part of the name or description"}},
	"GET /api/v1/clusters/{name}/extensions/profile": {Tag: "objects", Summary: "What the PostgreSQL image has installed; input of `pgforge extension fetch` on a machine with internet"},
	"POST /api/v1/extensions/images": {Tag: "objects", Summary: "Add packages to a PostgreSQL image without rolling it out (for a major upgrade)",
		In: ExtensionImageRequest{}, Reason: true, Job: true},
	"GET /api/v1/extensions/sources":              {Tag: "objects", Summary: "APT repositories extensions are downloaded from"},
	"PUT /api/v1/extensions/sources":              {Tag: "objects", Summary: "Turn downloads off or point them at mirrors", In: ExtensionSources{}},
	"GET /api/v1/clusters/{name}/extensions/deps": {Tag: "objects", Summary: "DROP EXTENSION dry run", Query: []string{"database!: database", "name!: extension"}},
	"POST /api/v1/clusters/{name}/extensions/update": {Tag: "objects", Summary: "ALTER EXTENSION ... UPDATE once every node runs the new image",
		Body: "`{database, name}`", Reason: true},
	"POST /api/v1/clusters/{name}/users/{user}/password": {Tag: "objects", Summary: "Set a new generated password for a declared login user and return it once", Reason: true},
	"GET /api/v1/clusters/{name}/timescale":              {Tag: "objects", Summary: "TimescaleDB on the primary: hypertables, compression, jobs, continuous aggregates"},
	"POST /api/v1/clusters/{name}/timescale/jobs/{id}": {Tag: "objects", Summary: "Run, pause or resume a TimescaleDB job",
		Body: "`{database, action: run | pause | resume}`", Reason: true},
	"POST /api/v1/clusters/{name}/timescale/ops": {Tag: "objects", Summary: "Run a TimescaleDB wizard step as a job", Reason: true, Job: true,
		Body: "`{op: create_hypertable | enable_compression | add_refresh_policy | remove_*_policy, database, ...}`. `create_hypertable` takes an empty table only; convert one with rows with `browser/convert`. Compression and retention policies are set with `timescale/lifetime`, which previews them."},
	"GET /api/v1/clusters/{name}/storage": {Tag: "objects", Summary: "Data disk forecast per server, growth of every hypertable and what compression would free"},
	"POST /api/v1/clusters/{name}/timescale/lifetime/preview": {Tag: "objects", Summary: "What a data lifetime would delete and compress now; changes nothing",
		In: agent.LifetimeRequest{}, Out: agent.LifetimePreview{}},
	"POST /api/v1/clusters/{name}/timescale/lifetime": {Tag: "objects", Summary: "Compress and delete old data of a hypertable by policy", Reason: true, Job: true,
		Desc: "`drop` repeats the chunks of the preview. The request is refused when the chunks changed since, and nothing outside the list is deleted by the job.",
		In:   LifetimeBody{}},

	// Templates.
	"GET /api/v1/templates":         {Tag: "templates", Summary: "Parameter templates", Out: []store.Template{}},
	"GET /api/v1/templates/{tname}": {Tag: "templates", Summary: "One parameter template", Out: store.Template{}},
	"PUT /api/v1/templates/{tname}": {Tag: "templates", Summary: "Store a parameter template", Reason: true, IfMatch: true,
		Body: "`{pg_major, description, parameters}` or `{from_cluster, description}`"},
	"DELETE /api/v1/templates/{tname}":     {Tag: "templates", Summary: "Delete a parameter template", Reason: true},
	"GET /api/v1/templates/{tname}/export": {Tag: "templates", Summary: "Export as YAML signed by the controller", Text: "application/yaml"},
	"POST /api/v1/templates/import": {Tag: "templates", Summary: "Import a signed template", Reason: true, Body: "the exported YAML",
		Query: []string{"name: store under this name", "allow_foreign: 1 accepts unsigned or foreign-signed files"}},

	// Audit.
	"GET /api/v1/audit": {Tag: "audit", Summary: "Audit log, newest first, with the hash chain verified",
		Query: []string{"actor: exact", "action: exact or a prefix ending in *", "target: exact", "q: detail substring", "since: RFC 3339 or YYYY-MM-DD", "until: RFC 3339 or YYYY-MM-DD",
			"before: paging cursor (next_before)", "limit: page size", "format: jsonl downloads the matching entries"}},
	"GET /api/v1/audit/export": {Tag: "audit", Summary: "SIEM export state per sink"},

	// Public API and GitOps.
	"GET /api/v1/openapi.json": {Tag: "api", Summary: "This OpenAPI document"},
	"POST /api/v1/gitops/plan": {Tag: "gitops", Summary: "Plan cluster.yaml files against the stored desired state; nothing is stored",
		In: GitOpsRequest{}, Out: GitOpsPlan{}, Query: []string{"format: markdown answers text/markdown for a merge request comment"}},
	"GET /api/v1/gitops":       {Tag: "gitops", Summary: "State of the controller's git poller and its last plan", Out: GitOpsStatus{}},
	"POST /api/v1/gitops/poll": {Tag: "gitops", Summary: "Check the polled git repository now"},

	// Outside /api.
	"GET /healthz":   {Tag: "system", Summary: "Liveness and version", Public: true},
	"GET /metrics":   {Tag: "system", Summary: "Controller metrics (Prometheus text)", Public: true, Text: "text/plain"},
	"GET /runbooks/": {Tag: "system", Summary: "Alert runbooks (viewer page, `{alert}.md` Markdown source, `index.json`)", Public: true, Text: "text/html"},
}

// rootRoutes are documented routes served outside the API mux.
var rootRoutes = []string{"POST /api/v1/login", "GET /healthz", "GET /metrics", "GET /runbooks/"}

// APIRoutes lists every documented route pattern ("METHOD /path"), sorted.
// The CLI checks its coverage against it.
func APIRoutes() []string {
	out := make([]string, 0, len(routeDocs))
	for k := range routeDocs {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// RoutePermission is the permission a route needs ("" for public routes).
func RoutePermission(pattern string) string {
	if routeDocs[pattern].Public {
		return ""
	}
	method, _, _ := strings.Cut(pattern, " ")
	return permFor(method, pattern)
}

var (
	openAPIOnce sync.Once
	openAPIDoc  []byte
)

// OpenAPI returns the OpenAPI 3.1 document of the controller.
func OpenAPI(version string) map[string]any {
	comps := schemaSet{}
	paths := map[string]map[string]any{}
	for _, pattern := range APIRoutes() {
		d := routeDocs[pattern]
		method, path, _ := strings.Cut(pattern, " ")
		if paths[path] == nil {
			paths[path] = map[string]any{}
		}
		paths[path][strings.ToLower(method)] = d.operation(pattern, method, path, comps)
	}
	tags := map[string]bool{}
	for _, d := range routeDocs {
		tags[d.Tag] = true
	}
	var tagList []map[string]string
	for _, t := range sortedKeys(tags) {
		tagList = append(tagList, map[string]string{"name": t})
	}
	comps["Error"] = map[string]any{"type": "object", "properties": map[string]any{"error": map[string]any{"type": "string"}}}
	comps["Held"] = map[string]any{"type": "object", "description": "The request waits for a second approver (four-eyes).",
		"properties": map[string]any{"approval_required": map[string]any{"type": "boolean"}, "approval": map[string]any{"$ref": "#/components/schemas/store.Approval"}, "message": map[string]any{"type": "string"}}}
	comps.of(reflect.TypeOf(store.Approval{}))
	return map[string]any{
		"openapi": "3.1.0",
		"info": map[string]any{
			"title":   "PGForge controller API",
			"version": version,
			"description": "Every /api route except POST /api/v1/login needs `Authorization: Bearer <value>` (a session, an API token or the bootstrap token). " +
				"`x-pgforge-permission` is the permission a route needs and `x-pgforge-scope` where it must hold: on the cluster in the path (`cluster`), on every cluster (`all-clusters`), or on some cluster (`any-cluster`; `filtered` leaves out what belongs to clusters the caller may not see). A cluster the caller may not read answers 404. " +
				"routes with `x-pgforge-four-eyes` may answer 202 and wait for a second approver. " +
				"Changes need `X-PGForge-Reason`; optimistic locking uses `If-Match: <base version>`.",
		},
		"servers":    []map[string]string{{"url": "/"}},
		"tags":       tagList,
		"security":   []map[string][]string{{"bearer": {}}},
		"paths":      paths,
		"components": map[string]any{"schemas": map[string]any(comps), "securitySchemes": map[string]any{"bearer": map[string]string{"type": "http", "scheme": "bearer"}}},
	}
}

func (d routeDoc) operation(pattern, method, path string, comps schemaSet) map[string]any {
	op := map[string]any{
		"operationId": operationID(method, path),
		"summary":     d.Summary,
		"tags":        []string{d.Tag},
	}
	if d.Desc != "" {
		op["description"] = d.Desc
	}
	var params []map[string]any
	for _, seg := range strings.Split(path, "/") {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			params = append(params, map[string]any{"name": strings.Trim(seg, "{}"), "in": "path", "required": true, "schema": map[string]string{"type": "string"}})
		}
	}
	for _, q := range d.Query {
		name, desc, _ := strings.Cut(q, ":")
		req := strings.HasSuffix(name, "!")
		params = append(params, map[string]any{"name": strings.TrimSuffix(name, "!"), "in": "query", "required": req,
			"description": strings.TrimSpace(desc), "schema": map[string]string{"type": "string"}})
	}
	if d.DryRun {
		params = append(params, map[string]any{"name": "dry_run", "in": "query", "description": "1 returns the plan and validation only; never held for approval",
			"schema": map[string]string{"type": "string"}})
	}
	if method != http.MethodGet && !d.Public {
		params = append(params, map[string]any{"name": "X-PGForge-Reason", "in": "header", "required": d.Reason,
			"description": "Why; written to the audit log", "schema": map[string]string{"type": "string"}})
	}
	if d.IfMatch {
		params = append(params, map[string]any{"name": "If-Match", "in": "header", "required": true,
			"description": "The base version (0 creates); a stale base answers 409", "schema": map[string]string{"type": "string"}})
	}
	if len(params) > 0 {
		op["parameters"] = params
	}
	switch {
	case d.YAML:
		op["requestBody"] = map[string]any{"required": true, "description": "A cluster spec (cluster.yaml); JSON is accepted too",
			"content": map[string]any{
				"application/yaml": map[string]any{"schema": comps.of(reflect.TypeOf(spec.Cluster{}))},
				"application/json": map[string]any{"schema": comps.of(reflect.TypeOf(spec.Cluster{}))},
			}}
	case d.In != nil || d.Body != "":
		sch := map[string]any{"type": "object"}
		if d.In != nil {
			sch = comps.of(reflect.TypeOf(d.In))
		}
		op["requestBody"] = map[string]any{"required": true, "description": d.Body, "content": map[string]any{"application/json": map[string]any{"schema": sch}}}
	}
	ok := map[string]any{"description": "OK"}
	switch {
	case d.Text != "":
		ok["content"] = map[string]any{d.Text: map[string]any{"schema": map[string]string{"type": "string"}}}
	case d.Job:
		ok["description"] = "The job started; follow it with GET /api/v1/jobs/{id}"
		ok["content"] = map[string]any{"application/json": map[string]any{"schema": comps.of(reflect.TypeOf(jobRef{}))}}
	case d.Out != nil:
		ok["content"] = map[string]any{"application/json": map[string]any{"schema": comps.of(reflect.TypeOf(d.Out))}}
	default:
		ok["content"] = map[string]any{"application/json": map[string]any{"schema": map[string]any{}}}
	}
	errRef := map[string]any{"application/json": map[string]any{"schema": map[string]string{"$ref": "#/components/schemas/Error"}}}
	resp := map[string]any{"200": ok, "400": map[string]any{"description": "Bad request", "content": errRef}}
	if d.Public {
		op["security"] = []any{}
	} else {
		resp["401"] = map[string]any{"description": "No or an invalid bearer value", "content": errRef}
		resp["403"] = map[string]any{"description": "The caller lacks the permission", "content": errRef}
		op["x-pgforge-permission"] = RoutePermission(pattern)
		op["x-pgforge-scope"] = scopeOf(pattern).String()
	}
	if _, ok := fourEyesRules[pattern]; ok {
		op["x-pgforge-four-eyes"] = true
		resp["202"] = map[string]any{"description": "Held for a second approver", "content": map[string]any{"application/json": map[string]any{"schema": map[string]string{"$ref": "#/components/schemas/Held"}}}}
	}
	if d.IfMatch {
		resp["409"] = map[string]any{"description": "The base version changed", "content": errRef}
		resp["428"] = map[string]any{"description": "If-Match is missing", "content": errRef}
	}
	op["responses"] = resp
	return op
}

// operationID turns "POST /api/v1/clusters/{name}/pitr/side" into
// "postClustersPitrSide" and keeps path parameters ("ByName").
func operationID(method, path string) string {
	var b strings.Builder
	b.WriteString(strings.ToLower(method))
	for _, seg := range strings.Split(strings.TrimPrefix(strings.TrimPrefix(path, "/api/v1"), "/"), "/") {
		if seg == "" {
			continue
		}
		by := false
		if strings.HasPrefix(seg, "{") {
			seg, by = strings.Trim(seg, "{}"), true
		}
		for _, w := range strings.FieldsFunc(seg, func(r rune) bool { return r == '-' || r == '_' || r == '.' }) {
			if by {
				b.WriteString("By")
				by = false
			}
			b.WriteString(strings.ToUpper(w[:1]) + w[1:])
		}
	}
	return b.String()
}

// schemaSet holds the component schemas, named after their Go types.
type schemaSet map[string]any

var (
	timeType = reflect.TypeOf(time.Time{})
	rawType  = reflect.TypeOf(json.RawMessage{})
)

// of returns the schema of t, registering named structs as components.
func (c schemaSet) of(t reflect.Type) map[string]any {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == timeType:
		return map[string]any{"type": "string", "format": "date-time"}
	case t == rawType:
		return map[string]any{}
	}
	switch t.Kind() {
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}
	case reflect.String:
		return map[string]any{"type": "string"}
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return map[string]any{"type": "string", "contentEncoding": "base64"}
		}
		return map[string]any{"type": "array", "items": c.of(t.Elem())}
	case reflect.Map:
		return map[string]any{"type": "object", "additionalProperties": c.of(t.Elem())}
	case reflect.Struct:
		if t.Name() == "" {
			return c.structSchema(t)
		}
		name := strings.ReplaceAll(t.String(), "controller.", "")
		ref := map[string]any{"$ref": "#/components/schemas/" + name}
		if _, ok := c[name]; !ok {
			c[name] = map[string]any{} // placeholder for recursive types
			c[name] = c.structSchema(t)
		}
		return ref
	}
	return map[string]any{}
}

func (c schemaSet) structSchema(t reflect.Type) map[string]any {
	props := map[string]any{}
	var required []string
	var embed []map[string]any
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			embed = append(embed, c.of(f.Type))
			continue
		}
		if name == "" {
			name = f.Name
		}
		props[name] = c.of(f.Type)
		if !slices.Contains(strings.Split(opts, ","), "omitempty") && f.Type.Kind() != reflect.Pointer {
			required = append(required, name)
		}
	}
	out := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		out["required"] = required
	}
	if len(embed) > 0 {
		return map[string]any{"allOf": append(embed, out)}
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (s *Server) getOpenAPI(w http.ResponseWriter, r *http.Request) {
	openAPIOnce.Do(func() {
		openAPIDoc, _ = json.Marshal(OpenAPI(s.Version))
	})
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(openAPIDoc)
}

// RouteMeta is what a client needs to call a route; the CLI builds its
// generic commands from it.
type RouteMeta struct {
	Summary string
	// Query lists the query parameters; a trailing "!" marks a required one.
	Query   []string
	Body    string // request body description ("" and !YAML: no body)
	YAML    bool   // the body is a cluster spec
	Reason  bool
	IfMatch bool
	Job     bool
	DryRun  bool
	Public  bool
	Text    string // non-JSON response media type
}

// Route returns the metadata of a documented route.
func Route(pattern string) (RouteMeta, bool) {
	d, ok := routeDocs[pattern]
	if !ok {
		return RouteMeta{}, false
	}
	m := RouteMeta{Summary: d.Summary, Body: d.Body, YAML: d.YAML, Reason: d.Reason, IfMatch: d.IfMatch, Job: d.Job, DryRun: d.DryRun, Public: d.Public, Text: d.Text}
	for _, q := range d.Query {
		name, _, _ := strings.Cut(q, ":")
		m.Query = append(m.Query, name)
	}
	if m.Body == "" && d.In != nil {
		m.Body = "JSON"
	}
	return m, true
}
