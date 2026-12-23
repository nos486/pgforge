package controller

import "github.com/nos486/pgforge/internal/agent"

// Route documentation of the phase 3-4 features that were built next to
// the public API document: controller backup, rotation, rolling updates
// and bundles, the internal registry, the major upgrade, the overview and
// shared templates, the controller standby, failover drills, the second
// backup repository and the DR site. Merged into routeDocs at start-up.

var featureDocs = map[string]routeDoc{
	// Overview and shared templates.
	"GET /api/v1/overview": {Tag: "clusters", Summary: "Every cluster on one page: health, leader, lag, backups, drift, alerts, versions",
		Query: []string{"live: 0 skips the live Patroni and agent reads and answers from the stored state only"}},
	"GET /api/v1/write-load": {Tag: "clusters", Summary: "Write distribution: how much each database of each cluster writes, how busy each primary is, and what that suggests",
		Query: []string{"range: 1h, 24h (default), 7d or 30d"}},
	"GET /api/v1/clusters/{name}/entry": {Tag: "clusters", Summary: "The shared address on this cluster: its routes, the clusters it can lead to, and which saved changes wait for Apply"},
	"PUT /api/v1/clusters/{name}/entry": {Tag: "clusters", Summary: "Store the shared address and its routes, here and in the clusters it leads to; Apply those in the returned order",
		Body: "`{enabled, port, max_client_conn, query_wait_timeout, routes: [{database, cluster}], at_dr_site?}`; `at_dr_site` turns it on at the cluster's other DR sites too, with the same routes (left out: as it is)", Reason: true},
	"GET /api/v1/clusters/{name}/moves": {Tag: "clusters", Summary: "Databases that move between clusters behind this cluster's shared address, with the live progress of the copy"},
	"POST /api/v1/clusters/{name}/moves/check": {Tag: "clusters", Summary: "Check a move without changing anything: blockers, users to create, tables that make the pause long",
		Body: "`{database, to}`"},
	"POST /api/v1/clusters/{name}/moves": {Tag: "clusters", Summary: "Start a move: opens the clusters for it (applies them) and starts the copy; the application is not affected",
		Body: "`{database, to, workers?}`", Reason: true},
	"POST /api/v1/clusters/{name}/moves/{database}": {Tag: "clusters", Summary: "Act on a move: switch the application over, stop or continue the copy, cancel, abandon a move that lost a cluster, or drop the old copy after it",
		Body: "`{action: switch|stop|continue|cancel|abandon|forget|drop_old, max_pause_seconds?, wait_seconds?, accept_problems?, accept_schema?, confirm?, without_backup?}`; `forget` drops only the record: of a move held after a restore of the controller, or of a finished one whose old cluster is lost. drop_old needs the database's name in `confirm` and a backup of the new cluster from after the move, unless `without_backup` is true", Reason: true},
	"GET /api/v1/templates/{tname}/sync": {Tag: "templates", Summary: "Which clusters follow a shared template and how far each one differs from it"},
	"PUT /api/v1/templates/{tname}/shared": {Tag: "templates", Summary: "Mark a template shared (clusters may follow it) or private",
		Body: "`{shared: true|false}`", Reason: true},
	"POST /api/v1/templates/{tname}/plan": {Tag: "templates", Summary: "Plan the template's parameters for several clusters (plans only; each cluster is applied on its own)",
		Body: "`{clusters: [...]}`", IfMatch: true},

	// Production readiness.
	"GET /api/v1/clusters/{name}/readiness": {Tag: "clusters", Summary: "Production readiness: verdict, score (0-100) and every check with its status (pass, fail, unknown, not_applicable), reason and fix",
		Query: []string{"refresh: 1 checks again instead of reusing a report of the last minutes"}},

	// Controller backup and standby.
	"GET /api/v1/controller/backups":        {Tag: "controller", Summary: "Controller backups: schedule, last result, archives and their copies, and the copies of images with added extensions"},
	"POST /api/v1/controller/backups":       {Tag: "controller", Summary: "Write an encrypted controller backup now", Reason: true},
	"GET /api/v1/controller/backups/{file}": {Tag: "controller", Summary: "Download an encrypted controller backup (only the recovery key opens it)"},
	"POST /api/v1/controller/recovery-key": {Tag: "controller", Summary: "Create the recovery key: the answer holds the private key, which is not stored and cannot be read again. It counts after a second call with its fingerprint in confirm. Refused when there is a key",
		Body: "`{confirm: fingerprint}` after the key is stored", Reason: true},
	"POST /api/v1/controller/restore": {Tag: "controller", Summary: "Replace the state of a controller without clusters by a controller backup, and restart",
		Body: "multipart form: `archive` (the .pgfbak file) and `key` (the recovery key's text) or `passphrase`", Reason: true},
	"GET /api/v1/controller/ha": {Tag: "controller", Summary: "This controller's role and epoch, its registered standbys and their last pull"},
	"POST /api/v1/controller/standbys": {Tag: "controller", Summary: "Register a standby controller (four-eyes; it receives every secret and the CA)",
		Body: "the standby's `standby-registration.json`", Reason: true},
	"DELETE /api/v1/controller/standbys/{sname}": {Tag: "controller", Summary: "Remove a standby controller and revoke its replication token", Reason: true},
	"POST /api/v1/controller/replica": {Tag: "controller", Summary: "Standby only (replication token): pull an encrypted copy of the controller state",
		Body: "`{standby, ...}`"},
	"POST /api/v1/controller/demote": {Tag: "controller", Summary: "Standby only (replication token): fence this controller after a promotion",
		Body: "`{epoch, standby, reason}`"},

	// Credentials and certificates.
	"GET /api/v1/clusters/{name}/secrets": {Tag: "security", Summary: "Managed secrets (never their values): purpose, last rotation, age, state"},
	"POST /api/v1/clusters/{name}/secrets/{secret}/rotate": {Tag: "security", Summary: "Rotate one secret, or `all` in the safe order, with a check and rollback",
		Reason: true, Job: true},
	"PUT /api/v1/clusters/{name}/maintenance": {Tag: "config", Summary: "Set the maintenance windows (scheduled restarts and certificate renewal run only inside them); controller-only, no rollout needed",
		Body: "`{windows: [\"sat 03:00-05:00\"]}` (cluster time zone; empty removes them)", Reason: true},
	"GET /api/v1/clusters/{name}/planned-stop": {Tag: "operations", Summary: "The newest planned stop of servers: how far it is, and what is not in order yet"},
	"POST /api/v1/clusters/{name}/planned-stop/check": {Tag: "operations", Summary: "What happens when servers are off for some hours: takeover, etcd majority, WAL room, backups. Changes nothing", Out: stopPlan{},
		Body: "`{servers: [name], minutes}`"},
	"POST /api/v1/clusters/{name}/planned-stop": {Tag: "operations", Summary: "Prepare servers for being off: move the primary role away and keep the expected alerts quiet, then watch until they caught up. It turns nothing off. For a stop that is open already, a new end",
		Body: "`{servers: [name], minutes, accept?}` (`accept` goes on with the risks of the check)", Reason: true, Job: true},
	"DELETE /api/v1/clusters/{name}/planned-stop": {Tag: "operations", Summary: "End a planned stop: its alerts are sent again, and nothing is checked", Reason: true},
	"GET /api/v1/clusters/{name}/certs":           {Tag: "security", Summary: "Every certificate on every node and the internal CA, with days left"},
	"POST /api/v1/clusters/{name}/certs/reissue": {Tag: "security", Summary: "Re-issue leaf certificates one server at a time with rolling reloads",
		Body: "`{nodes?: [...], all?: true, within_days?: 60}`", Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/certs/rescue": {Tag: "security", Summary: "Replace every certificate at once when some have already expired (reaches agents with expired, CA-signed certificates)",
		Reason: true, Job: true},

	// Backups.
	"PUT /api/v1/clusters/{name}/backups/repo2/credentials": {Tag: "backups", Summary: "Set the S3 access key of the second backup repository (stored encrypted)",
		Body: "`{key, secret}`", Reason: true},

	// Bundles and rolling updates.
	"GET /api/v1/bundles": {Tag: "updates", Summary: "Uploaded bundles and image archives with their status and images"},
	"POST /api/v1/bundles": {Tag: "updates", Summary: "Start a resumable upload",
		Body: "`{file_name, size, kind?}`; `kind: image` takes a plain `docker save` archive whose images are pushed under `unverified/`; `kind: extension` (admin) takes a `.deb` or an archive of an extension's files (with `pg_major` for plain files)"},
	"GET /api/v1/bundles/{id}": {Tag: "updates", Summary: "One upload: status, bytes received, manifest, images and digests"},
	"PUT /api/v1/bundles/{id}/data": {Tag: "updates", Summary: "Append a chunk (application/octet-stream); a wrong offset answers 409 with `received`",
		Query: []string{"offset!: the byte offset of this chunk"}, Body: "the raw bytes of the chunk"},
	"POST /api/v1/bundles/{id}/verify": {Tag: "updates", Summary: "Check the signature and every checksum (or read an image archive)", Reason: true},
	"POST /api/v1/bundles/{id}/push":   {Tag: "updates", Summary: "Push the images into the internal registry and record their digests", Reason: true},
	"DELETE /api/v1/bundles/{id}":      {Tag: "updates", Summary: "Remove an upload's files; images in the registry stay", Reason: true},
	"GET /api/v1/clusters/{name}/update": {Tag: "updates", Summary: "Plan a rolling image update: images that change, steps and checks",
		Query: []string{"bundle: a pushed bundle", "to_version: roll back to this version's images", "resume: 1 finishes a stopped update", "agents_only: 1 takes only the agents from the bundle", "ack_collation: 1 acknowledges a base image change"}},
	"POST /api/v1/clusters/{name}/update": {Tag: "updates", Summary: "Store the version pinned to the new digests and roll it out (four-eyes)",
		Body: "`{bundle | to_version | resume, agents_only?, ack_collation?, max_lag_bytes?}`", Reason: true, Job: true},
	"GET /api/v1/clusters/{name}/update/status":     {Tag: "updates", Summary: "Wanted and running image per server and service"},
	"GET /api/v1/clusters/{name}/update/extensions": {Tag: "updates", Summary: "Extensions with a newer default version"},
	"POST /api/v1/clusters/{name}/update/extensions": {Tag: "updates", Summary: "Restore point, then ALTER EXTENSION ... UPDATE on the primary (four-eyes; no way back)",
		Body: "`{restore_point?, only?}`", Reason: true, Job: true},

	// Internal registry.
	"GET /api/v1/registry/images": {Tag: "registry", Summary: "Every tag: digest, platform, size, trust and the clusters that use it; disk use"},
	"POST /api/v1/registry/images/trust": {Tag: "registry", Summary: "Copy an unsigned upload out of `unverified/` with the same digest (four-eyes)",
		Body: "`{repo, tag, to_tag?}`", Reason: true},
	"DELETE /api/v1/registry/images": {Tag: "registry", Summary: "Delete a tag no cluster or recent version uses",
		Query: []string{"repo!: repository", "tag!: tag"}, Reason: true},
	"POST /api/v1/registry/retention": {Tag: "registry", Summary: "Keep the newest N tags per repository plus every used tag (four-eyes unless a dry run)",
		Body: "`{keep, dry_run?}`", Reason: true},
	"POST /api/v1/registry/gc":                     {Tag: "registry", Summary: "Garbage collection; pushes are refused while it runs", Reason: true},
	"GET /api/v1/registry/consumers":               {Tag: "registry", Summary: "Servers outside the clusters that may pull"},
	"PUT /api/v1/registry/consumers/{consumer}":    {Tag: "registry", Summary: "Create a consumer or renew its token (shown once)", Body: "`{cidrs: [...]}`"},
	"DELETE /api/v1/registry/consumers/{consumer}": {Tag: "registry", Summary: "Revoke a consumer"},

	// Major upgrade.
	"GET /api/v1/clusters/{name}/upgrade": {Tag: "upgrade", Summary: "Plan a major upgrade (parameter migration, findings) or show the running one",
		Query: []string{"to: target major", "image: target image", "bridge_image: image with both majors", "keep_replica: replica that stays on the old major, or none", "ack_collation: 1 confirms the reindex plan"}},
	"POST /api/v1/clusters/{name}/upgrade/rehearse": {Tag: "upgrade", Summary: "Rehearse pg_upgrade on a restored backup on the repository host",
		Body: "`{to, image, bridge_image}`", Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/upgrade": {Tag: "upgrade", Summary: "Cut over to the new major (four-eyes; needs a passed rehearsal)",
		Body: "`{to, image, bridge_image, keep_replica?, ack_collation?}`", Reason: true, IfMatch: true, Job: true},
	"POST /api/v1/clusters/{name}/upgrade/continue": {Tag: "upgrade", Summary: "Go on with an upgrade, a finalize or a rollback that stopped with an error; without names dead servers to leave out",
		Body: "`{without?: [...]}`", Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/upgrade/undo": {Tag: "upgrade", Summary: "Bring the old major back before the new one started (nothing is lost)",
		Body: "`{without?: [...]}`", Reason: true, Job: true},
	"DELETE /api/v1/clusters/{name}/upgrade":        {Tag: "upgrade", Summary: "Forget an unfinished upgrade after a repair by hand; no server is touched", Reason: true},
	"POST /api/v1/clusters/{name}/upgrade/finalize": {Tag: "upgrade", Summary: "Drop the kept old-major replica and the old data", Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/upgrade/rollback": {Tag: "upgrade", Summary: "Go back to the old major (four-eyes; writes since the upgrade are lost); without names dead servers to leave out",
		Body: "`{without?: [...]}`", Reason: true, Job: true},

	// Backups of single tables and databases.
	"GET /api/v1/clusters/{name}/logical": {Tag: "backups", Summary: "Table and database backups on every server that can store them, with the running operation, schedules and free space"},
	"GET /api/v1/clusters/{name}/logical/catalog": {Tag: "backups", Summary: "Databases that can be backed up, and the tables of one with their sizes",
		Query: []string{"database: list the tables of this database"}},
	"POST /api/v1/clusters/{name}/logical": {Tag: "backups", Summary: "Back up some tables or one database, then restore the backup into a separate PostgreSQL and compare it",
		Body: "`{level: table|database, database, tables: [\"schema.table\"], store, side, workers, test_limit_gb}`", In: logicalBackupBody{}, Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/logical/{server}/cancel": {Tag: "backups", Summary: "Stop the running table or database operation of a server", Reason: true},
	"POST /api/v1/clusters/{name}/logical/{server}/{id}/test": {Tag: "backups", Summary: "Repeat the restore test of a stored backup",
		Body: "`{workers, test_limit_gb}`", In: logicalTestBody{}, Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/logical/{server}/{id}/restore": {Tag: "backups", Summary: "Restore a table or database backup next to the live data (copy) or in its place (replace: four-eyes)",
		Body: "`{mode: copy|replace, database, tables: [\"schema.table\"], overwrite, slow_ok, workers, confirm}`", In: logicalRestoreBody{}, Reason: true, Job: true},
	"DELETE /api/v1/clusters/{name}/logical/{server}/{id}": {Tag: "backups", Summary: "Delete a stored table or database backup (four-eyes)", Reason: true},

	// Migration from another PostgreSQL server.
	"GET /api/v1/clusters/{name}/migration": {Tag: "migration", Summary: "Migration sources (never their passwords) with the last check, trial and time estimate"},
	"PUT /api/v1/clusters/{name}/migration/{source}": {Tag: "migration", Summary: "Add or change a source (stored encrypted; an empty password keeps the stored one for the same server and user)",
		Body: "`{host, port?, database, user, password?, sslmode?}`", Reason: true},
	"DELETE /api/v1/clusters/{name}/migration/{source}": {Tag: "migration", Summary: "Remove a source, its password and its report", Reason: true},
	"POST /api/v1/clusters/{name}/migration/{source}/check": {Tag: "migration", Summary: "Read the source from the primary and list blockers, warnings and sizes (read-only on the source)",
		Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/migration/{source}/trial": {Tag: "migration", Summary: "Copy a sample of one table into a scratch database on the primary, compress it, measure and drop it",
		Body: "`{schema, table, workers?, sample_mb?}` (4 workers, 512 MB each)", Reason: true, Job: true},
	"GET /api/v1/clusters/{name}/migration/{source}/copy": {Tag: "migration", Summary: "Progress of the full copy, live from the primary, and the SQL that stops the writers of the source or gives it back to them"},
	"POST /api/v1/clusters/{name}/migration/{source}/copy": {Tag: "migration", Summary: "Start the full copy into a new database, or continue it; the source is only read",
		Body: "`{database?, workers?, accept_problems?, accept_schema?, source_gone?, logical?}`", Reason: true},
	"POST /api/v1/clusters/{name}/migration/{source}/copy/action": {Tag: "migration", Summary: "Stop the copy, switch over (after the writers of the source were stopped) or forget it (the copied database stays)",
		Body: "`{action: stop|switch|forget, max_pause_seconds?}`", Reason: true},

	// Failover drills.
	"GET /api/v1/clusters/{name}/drills": {Tag: "drills", Summary: "Failover drill reports, newest first"},
	"POST /api/v1/clusters/{name}/drills": {Tag: "drills", Summary: "Start a failover drill (four-eyes unless the cluster is marked non-production)",
		Body: "`{scenario, node?, ...}`", Reason: true, DryRun: true},
	"POST /api/v1/clusters/{name}/drills/stop": {Tag: "drills", Summary: "Stop the running drill and undo its fault"},
	"GET /api/v1/clusters/{name}/drills/{id}":  {Tag: "drills", Summary: "One drill report: timeline, RTO, RPO, SLA result"},
	"GET /api/v1/clusters/{name}/drills/{id}/export": {Tag: "drills", Summary: "A drill report as a document",
		Query: []string{"format: markdown or json"}},

	// Database browser.
	"GET /api/v1/clusters/{name}/browser/databases": {Tag: "browser", Summary: "Databases with their owner, size and connections", Query: browserNodeQuery},
	"GET /api/v1/clusters/{name}/browser/tree": {Tag: "browser", Summary: "Schemas, tables and views of a database with estimated rows and size",
		Query: append([]string{"db!: database"}, browserNodeQuery...)},
	"GET /api/v1/clusters/{name}/browser/table": {Tag: "browser", Summary: "One table: columns, indexes, constraints, grants, settings, hypertable state",
		Query: append([]string{"db!: database", "schema!: schema", "table!: table"}, browserNodeQuery...)},
	"GET /api/v1/clusters/{name}/browser/chunks": {Tag: "browser", Summary: "The chunks of a hypertable, oldest first",
		Query: append([]string{"db!: database", "schema!: schema", "table!: table"}, browserNodeQuery...)},
	"GET /api/v1/clusters/{name}/browser/access": {Tag: "browser", Summary: "What every role may do in each schema of a database, memberships included",
		Query: append([]string{"db!: database"}, browserNodeQuery...)},
	"PUT /api/v1/clusters/{name}/browser/access": {Tag: "browser", Summary: "Give a role no access, read or write to all tables of a schema, those made later included",
		In: agent.SchemaAccess{}, Reason: true},
	"GET /api/v1/clusters/{name}/browser/report": {Tag: "browser", Summary: "Report over all databases: sizes, largest tables, unused, duplicate and broken indexes, dead rows, tables without a key, roles",
		Out: BrowserReport{}, Query: browserNodeQuery},
	"POST /api/v1/clusters/{name}/browser/rows": {Tag: "browser", Summary: "One page of a table (nothing is counted; at most 20 seconds)",
		In: BrowserRowsRequest{}, Out: agent.BrowseResult{}, Query: browserNodeQuery},
	"POST /api/v1/clusters/{name}/browser/query": {Tag: "browser", Summary: "Run one read-only SQL statement with a time and row limit",
		In: BrowserQueryRequest{}, Out: agent.BrowseResult{}, Query: browserNodeQuery},
	"POST /api/v1/clusters/{name}/browser/execute": {Tag: "browser", Summary: "Run one SQL statement that may change data, on the primary, and commit it",
		In: BrowserQueryRequest{}, Out: agent.BrowseResult{}, Reason: true},
	"POST /api/v1/clusters/{name}/browser/edit": {Tag: "browser", Summary: "Insert, update and delete rows by primary key in one transaction",
		In: BrowserEditRequest{}, Reason: true},
	"POST /api/v1/clusters/{name}/browser/table": {Tag: "browser", Summary: "One table operation: rename, comment, owner, grant, revoke, settings, chunk interval, indexes, vacuum, analyze",
		Desc: "Quick operations answer when done; vacuum, analyze and index work answer 202 with a job.", In: agent.TableOp{}, Reason: true},
	"POST /api/v1/clusters/{name}/browser/compression": {Tag: "browser", Summary: "Compress or decompress a hypertable chunk by chunk, with a disk space check before each chunk",
		In: BrowserCompressionRequest{}, Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/browser/convert/plan": {Tag: "browser", Summary: "Preview turning a table into a TimescaleDB hypertable, or back: what stops it, the space it needs and what changes for applications",
		In: agent.ConvertRequest{}, Out: agent.ConvertPlan{}},
	"POST /api/v1/clusters/{name}/browser/convert": {Tag: "browser", Summary: "Turn a table into a hypertable, or back, while applications keep using it",
		Desc: "The rows are copied to a second table in time ranges, changes made meanwhile are repeated, and the tables are exchanged under a short lock. The old copy is kept. A stopped or failed conversion is continued or cancelled with `action`.", In: ConvertBody{}, Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/browser/jobs/{job}/stop": {Tag: "browser", Summary: "Stop a compression or conversion job after the part it works on"},

	// DR site.
	"GET /api/v1/clusters/{name}/dr":       {Tag: "dr", Summary: "DR state of a primary or standby cluster: role, lag, last sync and drills"},
	"POST /api/v1/clusters/{name}/dr/sync": {Tag: "dr", Summary: "Copy the primary site's secrets and settings to the DR site now", Reason: true},
	"POST /api/v1/clusters/{name}/dr/promote": {Tag: "dr", Summary: "Promote the DR site (four-eyes; unreceived writes are lost)",
		Reason: true, Job: true, DryRun: true},
	"POST /api/v1/clusters/{name}/dr/switchover": {Tag: "dr", Summary: "Planned switch of the primary to the DR site (four-eyes)",
		Reason: true, Job: true, DryRun: true},
	"POST /api/v1/clusters/{name}/dr/replaced": {Tag: "dr", Summary: "Act on an old primary site that its DR site replaced (four-eyes): stop its PostgreSQL now, or release it, so that it runs on its own",
		Body: "`{action: stop|release, confirm}`", Reason: true},
	"POST /api/v1/clusters/{name}/dr/finish": {Tag: "dr", Summary: "End a role change that stopped in between now (four-eyes): forward when the DR site is already promoted, back when it is not",
		Body: "`{confirm}`", Reason: true, Job: true},
	"POST /api/v1/clusters/{name}/dr/failback": {Tag: "dr", Summary: "Rebuild the old primary site as a standby of the new one (four-eyes)",
		Reason: true, Job: true, DryRun: true},
	"POST /api/v1/clusters/{name}/dr/rebuild": {Tag: "dr", Summary: "Rebuild the DR site from its primary site (four-eyes; local data is set aside)",
		Reason: true, Job: true, DryRun: true},
	"GET /api/v1/clusters/{name}/dr/space": {Tag: "dr", Summary: "Per database server: the size of its data, the free space, and the copies that a DR rebuild set aside"},
	"POST /api/v1/clusters/{name}/dr/drop-copy": {Tag: "dr", Summary: "Delete a copy that a DR rebuild set aside (four-eyes)",
		Body: "`{server, copy, confirm}`", Reason: true, Job: true},
	"GET /api/v1/clusters/{name}/dr/drills": {Tag: "dr", Summary: "DR drill reports"},
	"POST /api/v1/clusters/{name}/dr/drills": {Tag: "dr", Summary: "Run a DR drill (a switchover drill needs four-eyes)",
		Body: "`{mode}`", Reason: true, Job: true, DryRun: true},
	"GET /api/v1/clusters/{name}/dr/drills/{id}": {Tag: "dr", Summary: "One DR drill report",
		Query: []string{"format: markdown or json"}},
}

var browserNodeQuery = []string{"node: a database server to read from; default the primary"}

func init() {
	for k, v := range featureDocs {
		if _, dup := routeDocs[k]; !dup {
			routeDocs[k] = v
		}
	}
}
