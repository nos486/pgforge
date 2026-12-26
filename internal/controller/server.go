// Package controller is the PgFort controller API (plan §1, §8, §8b). It
// holds the cluster desired state with optimistic locking and immutable
// versions, validation, Plan (render + checks), Apply (rollout jobs through
// the agents), the parameter catalog, and the audit log.
package controller

import (
	"context"
	"crypto/x509"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/catalog"
	"github.com/nos486/pgfort/internal/chaos"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/ctlbackup"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/pgconfig"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/siem"
	"github.com/nos486/pgfort/internal/sizing"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/store"
	"github.com/nos486/pgfort/internal/tune"
)

//go:embed ui/*
var uiFS embed.FS

// Server is the controller HTTP API.
type Server struct {
	Store    *store.Store
	Compat   *compat.File
	Catalogs map[int]*catalog.Catalog
	// Token is the bootstrap admin token (break-glass); it can be turned off
	// with the bootstrap_token_disabled setting once users exist.
	Token   string
	Version string
	Log     *slog.Logger
	// Connect opens agent connections for Apply; nil disables Apply.
	Connect      Connector
	ApplyOptions orchestrator.Options
	// OperatorCheck says the http.Server uses ConnContext, so a new firewall
	// on the controller's server is confirmed only after the browser that
	// started the change got through it (reach.go).
	OperatorCheck bool
	reach         reach
	ConfigOptions pgconfig.Options
	// BackupPoll is how often a backup job polls the repository host.
	BackupPoll time.Duration
	// CA is the internal CA; certificate re-issue needs it.
	CA *ca.CA
	// ConnectRescue reaches agents whose certificates expired (certs/rescue).
	ConnectRescue Connector
	// ServedCert reads the certificate a TLS service presents, also an expired
	// one; nil skips the check of running services.
	ServedCert func(ctx context.Context, addr string) (*x509.Certificate, error)
	// ScrapeRead reads a metrics address with the scrape certificate; nil does
	// it over the network (scrapekey.go).
	ScrapeRead func(ctx context.Context, url string) error
	// AuditExport ships the audit log to syslog/SIEM; nil disables it.
	AuditExport *siem.Shipper
	// Clock replaces time.Now in tests of maintenance windows.
	Clock func() time.Time
	// CtlBackup writes the controller's own nightly backup (nil: not configured).
	CtlBackup *ctlbackup.Scheduler
	// Restart ends the process so that it starts again on a restored state
	// (docker restarts it); nil refuses a restore from the panel.
	Restart func()
	// HA is the controller's role, its standbys and fencing (nil: always active).
	HA *ControllerHA
	// ChaosEnv replaces the live failover drill environment in tests.
	ChaosEnv func(c *spec.Cluster) (chaos.Env, error)
	// SetupDial replaces the SSH connection of the first setup in tests.
	SetupDial SetupDialer
	// GitOps turns on the poller of a local git repository; nil disables it.
	GitOps *GitOpsConfig

	// Bundles stores uploaded bundles and pushes their images; nil disables them.
	Bundles *Bundles
	// Packages is the directory with the bundle's offline host packages, from
	// which the first setup installs Docker and the base tools on new servers.
	Packages string
	// RegistryDataDir is the registry storage directory, for disk usage.
	RegistryDataDir string

	// ExtensionHTTP reaches the APT repositories; nil uses the default client.
	ExtensionHTTP *http.Client

	exts extensionState
	// MonitoringURLs are VictoriaMetrics and vmalert on this host.
	MonitoringURLs MonitoringURLs

	jobs       jobs
	renew      renewState
	scrapeKeys scrapeKeys
	registry   registryState
	drift      driftCache
	// migrationTrouble says per cluster/source why a wanted copy does not get
	// on. MigrationLoop writes it.
	migrationTrouble sync.Map
	probes           probeCache
	pitr             pitrRequests
	points           sync.Mutex // the list of restore points
	ownServers       sync.Mutex // strangers.go
	stops            sync.Mutex // the stored planned stops
	vault            vaultState
	images           imageCopies
	drills           drillRuns
	gitops           gitopsState
	browser          browserState

	readiness readinessCache

	api      *http.ServeMux // the API routes, for replaying approved requests
	authMu   sync.Mutex
	totpUsed map[string]uint64 // last TOTP step used per user (no replays)
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("GET /api/v1/compat", s.getCompat)
	api.HandleFunc("POST /api/v1/validate", s.validate)
	api.HandleFunc("POST /api/v1/preview", s.preview)
	api.HandleFunc("POST /api/v1/setup/probe", s.setupProbe)
	api.HandleFunc("POST /api/v1/setup/propose", s.setupPropose)
	api.HandleFunc("POST /api/v1/setup/install", s.setupInstall)
	api.HandleFunc("GET /api/v1/tune", s.tune)
	api.HandleFunc("GET /api/v1/clusters", s.listClusters)
	api.HandleFunc("GET /api/v1/clusters/{name}", s.getCluster)
	api.HandleFunc("PUT /api/v1/clusters/{name}", s.putCluster)
	api.HandleFunc("GET /api/v1/clusters/{name}/remove", s.getRemoval)
	api.HandleFunc("POST /api/v1/clusters/{name}/remove", s.removeCluster)
	api.HandleFunc("GET /api/v1/removed-clusters", s.listRemoved)
	api.HandleFunc("POST /api/v1/removed-clusters/{id}/take-back", s.takeBack)
	api.HandleFunc("GET /api/v1/clusters/{name}/history", s.history)
	api.HandleFunc("GET /api/v1/clusters/{name}/plan", s.plan)
	api.HandleFunc("POST /api/v1/clusters/{name}/apply", s.apply)
	api.HandleFunc("GET /api/v1/jobs/{id}", s.getJob)
	api.HandleFunc("GET /api/v1/clusters/{name}/jobs", s.listJobs)
	api.HandleFunc("POST /api/v1/clusters/{name}/jobs/{job}/stop", s.stopJob)
	api.HandleFunc("POST /api/v1/clusters/{name}/config/plan", s.configPlan)
	api.HandleFunc("POST /api/v1/clusters/{name}/config/apply", s.configApply)
	api.HandleFunc("POST /api/v1/clusters/{name}/restart", s.rollingRestart)
	api.HandleFunc("GET /api/v1/clusters/{name}/status", s.clusterStatus)
	api.HandleFunc("POST /api/v1/clusters/{name}/switchover", s.switchover)
	api.HandleFunc("GET /api/v1/clusters/{name}/backups", s.backupStatus)
	api.HandleFunc("GET /api/v1/clusters/{name}/backups/space", s.backupSpace)
	api.HandleFunc("POST /api/v1/clusters/{name}/backups", s.backupRun)
	api.HandleFunc("PUT /api/v1/clusters/{name}/backups/repo2/credentials", s.putRepo2Credentials)
	api.HandleFunc("GET /api/v1/clusters/{name}/logical", s.logicalList)
	api.HandleFunc("GET /api/v1/clusters/{name}/logical/catalog", s.logicalCatalog)
	api.HandleFunc("POST /api/v1/clusters/{name}/logical", s.logicalBackup)
	api.HandleFunc("POST /api/v1/clusters/{name}/logical/{server}/cancel", s.logicalCancel)
	api.HandleFunc("POST /api/v1/clusters/{name}/logical/{server}/{id}/test", s.logicalTest)
	api.HandleFunc("POST /api/v1/clusters/{name}/logical/{server}/{id}/restore", s.logicalRestore)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/logical/{server}/{id}", s.logicalDelete)
	api.HandleFunc("GET /api/v1/clusters/{name}/pitr", s.pitrStatus)
	api.HandleFunc("POST /api/v1/clusters/{name}/pitr/check", s.pitrCheck)
	api.HandleFunc("POST /api/v1/clusters/{name}/pitr/side", s.pitrSide)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/pitr/side", s.pitrSideDrop)
	api.HandleFunc("POST /api/v1/clusters/{name}/pitr/in-place", s.pitrInPlaceRequest)
	api.HandleFunc("POST /api/v1/clusters/{name}/pitr/in-place/{id}/approve", s.pitrInPlaceApprove)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/pitr/in-place/{id}", s.pitrInPlaceCancel)
	api.HandleFunc("POST /api/v1/clusters/{name}/pitr/in-place/{id}/continue", s.pitrInPlaceContinue)
	api.HandleFunc("POST /api/v1/clusters/{name}/restore-points", s.restorePoint)
	api.HandleFunc("POST /api/v1/clusters/{name}/members/{member}/restart", s.restartMember)
	api.HandleFunc("POST /api/v1/clusters/{name}/members/{member}/reinit", s.reinitMember)
	api.HandleFunc("POST /api/v1/clusters/{name}/members/{member}/move-wal", s.moveMemberWAL)
	api.HandleFunc("GET /api/v1/clusters/{name}/nodes", s.listNodes)
	api.HandleFunc("POST /api/v1/clusters/{name}/nodes", s.addNode)
	api.HandleFunc("POST /api/v1/clusters/{name}/nodes/prepare", s.prepareNode)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/nodes/{node}", s.removeNode)
	api.HandleFunc("POST /api/v1/clusters/{name}/nodes/{node}/replace", s.replaceNode)
	api.HandleFunc("PUT /api/v1/clusters/{name}/etcd", s.setEtcdMembers)
	api.HandleFunc("GET /api/v1/clusters/{name}/upgrade", s.getUpgrade)
	api.HandleFunc("POST /api/v1/clusters/{name}/upgrade/rehearse", s.upgradeRehearse)
	api.HandleFunc("POST /api/v1/clusters/{name}/upgrade", s.upgradeRun)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/upgrade", s.upgradeDrop)
	api.HandleFunc("POST /api/v1/clusters/{name}/upgrade/continue", s.upgradeContinue)
	api.HandleFunc("POST /api/v1/clusters/{name}/upgrade/undo", s.upgradeUndo)
	api.HandleFunc("POST /api/v1/clusters/{name}/upgrade/finalize", s.upgradeFinalize)
	api.HandleFunc("POST /api/v1/clusters/{name}/upgrade/rollback", s.upgradeRollback)
	api.HandleFunc("GET /api/v1/clusters/{name}/dr", s.getDR)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/sync", s.drSync)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/promote", s.drPromote)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/failback", s.drFailback)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/replaced", s.drReplaced)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/finish", s.drFinish)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/rebuild", s.drRebuild)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/switchover", s.drSwitchover)
	api.HandleFunc("GET /api/v1/clusters/{name}/dr/space", s.drSpace)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/drop-copy", s.drDropCopy)
	api.HandleFunc("GET /api/v1/clusters/{name}/dr/drills", s.drillList)
	api.HandleFunc("POST /api/v1/clusters/{name}/dr/drills", s.drillStart)
	api.HandleFunc("GET /api/v1/clusters/{name}/dr/drills/{id}", s.drillGet)
	api.HandleFunc("GET /api/v1/clusters/{name}/scheduled", s.listScheduled)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/scheduled/{id}", s.cancelScheduled)
	api.HandleFunc("GET /api/v1/clusters/{name}/diff", s.versionDiff)
	api.HandleFunc("POST /api/v1/clusters/{name}/hba/simulate", s.hbaSimulate)
	api.HandleFunc("GET /api/v1/clusters/{name}/drift", s.getDrift)
	api.HandleFunc("POST /api/v1/clusters/{name}/drift/resolve", s.resolveDrift)
	api.HandleFunc("GET /api/v1/clusters/{name}/export", s.exportCluster)
	api.HandleFunc("GET /api/v1/clusters/{name}/objects", s.getObjects)
	api.HandleFunc("POST /api/v1/clusters/{name}/objects/sync", s.objectsSync)
	api.HandleFunc("POST /api/v1/clusters/{name}/objects/drop", s.objectsDrop)
	api.HandleFunc("GET /api/v1/clusters/{name}/extensions", s.listExtensions)
	api.HandleFunc("POST /api/v1/clusters/{name}/extensions", s.addExtension)
	api.HandleFunc("POST /api/v1/clusters/{name}/extensions/remove", s.removeExtension)
	api.HandleFunc("GET /api/v1/clusters/{name}/extensions/search", s.searchExtensions)
	api.HandleFunc("GET /api/v1/clusters/{name}/extensions/profile", s.extensionProfile)
	api.HandleFunc("POST /api/v1/extensions/images", s.buildExtensionImage)
	api.HandleFunc("GET /api/v1/extensions/sources", s.getExtensionSources)
	api.HandleFunc("PUT /api/v1/extensions/sources", s.putExtensionSources)
	api.HandleFunc("GET /api/v1/clusters/{name}/extensions/deps", s.extensionDeps)
	api.HandleFunc("POST /api/v1/clusters/{name}/extensions/update", s.extensionUpdate)
	api.HandleFunc("POST /api/v1/clusters/{name}/users/{user}/password", s.rotatePassword)
	api.HandleFunc("GET /api/v1/clusters/{name}/timescale", s.getTimescale)
	api.HandleFunc("POST /api/v1/clusters/{name}/timescale/jobs/{id}", s.timescaleJob)
	api.HandleFunc("POST /api/v1/clusters/{name}/timescale/ops", s.timescaleOp)
	api.HandleFunc("GET /api/v1/clusters/{name}/storage", s.getStorage)
	api.HandleFunc("POST /api/v1/clusters/{name}/timescale/lifetime/preview", s.lifetimePreview)
	api.HandleFunc("POST /api/v1/clusters/{name}/timescale/lifetime", s.setLifetime)
	api.HandleFunc("GET /api/v1/clusters/{name}/readiness", s.getReadiness)
	api.HandleFunc("GET /api/v1/clusters/{name}/migration", s.getMigration)
	api.HandleFunc("PUT /api/v1/clusters/{name}/migration/{source}", s.putMigrationSource)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/migration/{source}", s.deleteMigrationSource)
	api.HandleFunc("POST /api/v1/clusters/{name}/migration/{source}/check", s.migrationCheck)
	api.HandleFunc("POST /api/v1/clusters/{name}/migration/{source}/trial", s.migrationTrial)
	api.HandleFunc("GET /api/v1/clusters/{name}/migration/{source}/copy", s.getMigrationCopy)
	api.HandleFunc("POST /api/v1/clusters/{name}/migration/{source}/copy", s.startMigrationCopy)
	api.HandleFunc("POST /api/v1/clusters/{name}/migration/{source}/copy/action", s.migrationCopyAction)
	api.HandleFunc("GET /api/v1/clusters/{name}/suggestions", s.getSuggestions)
	api.HandleFunc("GET /api/v1/clusters/{name}/tuning", s.getTuning)
	api.HandleFunc("GET /api/v1/clusters/{name}/effective", s.getEffective)
	api.HandleFunc("GET /api/v1/clusters/{name}/activity", s.getActivity)
	api.HandleFunc("POST /api/v1/clusters/{name}/activity/{pid}/{action}", s.signalSession)
	api.HandleFunc("GET /api/v1/clusters/{name}/wal", s.getWAL)
	api.HandleFunc("GET /api/v1/clusters/{name}/replication", s.getReplication)
	api.HandleFunc("PUT /api/v1/clusters/{name}/replication", s.putReplication)
	api.HandleFunc("GET /api/v1/clusters/{name}/diskguard", s.getDiskGuard)
	api.HandleFunc("POST /api/v1/clusters/{name}/newer-version", s.takeNewerCopy)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/wal/reserve", s.freeWALReserve)
	api.HandleFunc("GET /api/v1/clusters/{name}/metrics", s.getMetrics)
	api.HandleFunc("GET /api/v1/clusters/{name}/prometheus/{path...}", s.getPrometheus)
	api.HandleFunc("GET /api/v1/clusters/{name}/alerts", s.getClusterAlerts)
	api.HandleFunc("GET /api/v1/alerts", s.getAlerts)
	api.HandleFunc("GET /api/v1/clusters/{name}/alerts/rules", s.getAlertRules)
	api.HandleFunc("GET /api/v1/clusters/{name}/logs", s.getLogs)
	api.HandleFunc("PUT /api/v1/clusters/{name}/logs/settings", s.putLogSettings)
	api.HandleFunc("GET /api/v1/clusters/{name}/alerts/settings", s.getAlertSettings)
	api.HandleFunc("PUT /api/v1/clusters/{name}/alerts/settings", s.putAlertSettings)
	api.HandleFunc("POST /api/v1/clusters/{name}/alerts/test", s.postTestAlert)
	api.HandleFunc("GET /api/v1/clusters/{name}/silences", s.getSilences)
	api.HandleFunc("POST /api/v1/clusters/{name}/silences", s.postSilence)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/silences/{id}", s.deleteSilence)
	api.HandleFunc("GET /api/v1/clusters/{name}/correlation", s.getCorrelation)
	api.HandleFunc("GET /api/v1/clusters/{name}/correlation/{job}", s.getCorrelationOne)
	api.HandleFunc("GET /api/v1/clusters/{name}/secrets", s.getSecrets)
	api.HandleFunc("POST /api/v1/clusters/{name}/secrets/{secret}/rotate", s.rotateSecret)
	api.HandleFunc("GET /api/v1/clusters/{name}/certs", s.getCerts)
	api.HandleFunc("POST /api/v1/clusters/{name}/certs/reissue", s.reissueCerts)
	api.HandleFunc("POST /api/v1/clusters/{name}/certs/rescue", s.rescueCerts)
	api.HandleFunc("PUT /api/v1/clusters/{name}/maintenance", s.putMaintenance)
	api.HandleFunc("GET /api/v1/clusters/{name}/planned-stop", s.getPlannedStop)
	api.HandleFunc("POST /api/v1/clusters/{name}/planned-stop/check", s.checkPlannedStop)
	api.HandleFunc("POST /api/v1/clusters/{name}/planned-stop", s.startPlannedStop)
	api.HandleFunc("DELETE /api/v1/clusters/{name}/planned-stop", s.endPlannedStop)
	api.HandleFunc("GET /api/v1/clusters/{name}/queries", s.getQueries)
	api.HandleFunc("POST /api/v1/clusters/{name}/queries/reset", s.resetQueries)
	api.HandleFunc("GET /api/v1/clusters/{name}/update", s.updatePlan)
	api.HandleFunc("POST /api/v1/clusters/{name}/update", s.startUpdate)
	api.HandleFunc("GET /api/v1/clusters/{name}/update/status", s.updateStatus)
	api.HandleFunc("GET /api/v1/clusters/{name}/update/extensions", s.extensionStatus)
	api.HandleFunc("POST /api/v1/clusters/{name}/update/extensions", s.updateExtensions)
	api.HandleFunc("GET /api/v1/bundles", s.listBundles)
	api.HandleFunc("POST /api/v1/bundles", s.createBundle)
	api.HandleFunc("GET /api/v1/bundles/{id}", s.getBundle)
	api.HandleFunc("PUT /api/v1/bundles/{id}/data", s.uploadChunk)
	api.HandleFunc("POST /api/v1/bundles/{id}/verify", s.verifyBundle)
	api.HandleFunc("POST /api/v1/bundles/{id}/push", s.pushBundle)
	api.HandleFunc("DELETE /api/v1/bundles/{id}", s.deleteBundle)
	api.HandleFunc("GET /api/v1/registry/images", s.registryImages)
	api.HandleFunc("POST /api/v1/registry/images/trust", s.trustImage)
	api.HandleFunc("DELETE /api/v1/registry/images", s.deleteImage)
	api.HandleFunc("POST /api/v1/registry/retention", s.retention)
	api.HandleFunc("POST /api/v1/registry/gc", s.registryGC)
	api.HandleFunc("GET /api/v1/registry/consumers", s.listConsumers)
	api.HandleFunc("PUT /api/v1/registry/consumers/{consumer}", s.putConsumer)
	api.HandleFunc("DELETE /api/v1/registry/consumers/{consumer}", s.deleteConsumer)
	api.HandleFunc("GET /api/v1/clusters/{name}/drills", s.listDrills)
	api.HandleFunc("POST /api/v1/clusters/{name}/drills", s.startDrill)
	api.HandleFunc("POST /api/v1/clusters/{name}/drills/stop", s.stopDrill)
	api.HandleFunc("GET /api/v1/clusters/{name}/drills/{id}", s.getDrill)
	api.HandleFunc("GET /api/v1/clusters/{name}/drills/{id}/export", s.exportDrill)
	api.HandleFunc("GET /api/v1/templates", s.listTemplates)
	api.HandleFunc("POST /api/v1/templates/import", s.importTemplate)
	api.HandleFunc("GET /api/v1/templates/{tname}", s.getTemplate)
	api.HandleFunc("PUT /api/v1/templates/{tname}", s.putTemplate)
	api.HandleFunc("DELETE /api/v1/templates/{tname}", s.deleteTemplate)
	api.HandleFunc("GET /api/v1/templates/{tname}/export", s.exportTemplate)
	api.HandleFunc("PUT /api/v1/templates/{tname}/shared", s.putTemplateShared)
	api.HandleFunc("GET /api/v1/templates/{tname}/sync", s.getTemplateSync)
	api.HandleFunc("POST /api/v1/templates/{tname}/plan", s.templateBulkPlan)
	api.HandleFunc("GET /api/v1/overview", s.getOverview)
	api.HandleFunc("GET /api/v1/write-load", s.getWriteLoad)
	api.HandleFunc("GET /api/v1/clusters/{name}/entry", s.getEntry)
	api.HandleFunc("PUT /api/v1/clusters/{name}/entry", s.putEntry)
	api.HandleFunc("GET /api/v1/clusters/{name}/moves", s.getMoves)
	api.HandleFunc("POST /api/v1/clusters/{name}/moves", s.postMove)
	api.HandleFunc("POST /api/v1/clusters/{name}/moves/check", s.postMoveCheck)
	api.HandleFunc("POST /api/v1/clusters/{name}/moves/{database}", s.postMoveAction)
	api.HandleFunc("GET /api/v1/catalog/{major}", s.getCatalog)
	api.HandleFunc("POST /api/v1/catalog/{major}/check", s.checkParam)
	api.HandleFunc("GET /api/v1/audit", s.audit)
	api.HandleFunc("GET /api/v1/controller/backups", s.getControllerBackups)
	api.HandleFunc("POST /api/v1/controller/backups", s.runControllerBackup)
	api.HandleFunc("GET /api/v1/controller/backups/{file}", s.downloadControllerBackup)
	api.HandleFunc("POST /api/v1/controller/recovery-key", s.createRecoveryKey)
	api.HandleFunc("POST /api/v1/controller/restore", s.restoreController)
	api.HandleFunc("GET /api/v1/audit/export", s.getAuditExport)
	api.HandleFunc("GET /api/v1/controller/ha", s.getControllerHA)
	api.HandleFunc("POST /api/v1/controller/standbys", s.addStandby)
	api.HandleFunc("DELETE /api/v1/controller/standbys/{sname}", s.removeStandby)
	api.HandleFunc("POST /api/v1/controller/replica", s.replica)
	api.HandleFunc("POST /api/v1/controller/demote", s.demote)
	api.HandleFunc("GET /api/v1/openapi.json", s.getOpenAPI)
	api.HandleFunc("POST /api/v1/gitops/plan", s.gitopsPlan)
	api.HandleFunc("GET /api/v1/gitops", s.getGitOps)
	api.HandleFunc("POST /api/v1/gitops/poll", s.pollGitOps)

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "version": s.Version})
	})
	root.HandleFunc("GET /metrics", s.metrics)
	root.HandleFunc("GET /runbooks/", s.runbooks)
	s.browserRoutes(api)
	s.registerAuthRoutes(api)
	s.api = api
	root.Handle("/api/", s.auth(api))
	sub, _ := fs.Sub(uiFS, "ui")
	root.Handle("/", http.FileServerFS(sub))
	return s.seen(securityHeaders(root))
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'self'")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) getCompat(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Compat)
}

// parseSpec accepts YAML or JSON (JSON is valid YAML).
func parseSpec(r io.Reader) (*spec.Cluster, string, error) {
	b, err := io.ReadAll(io.LimitReader(r, 4<<20))
	if err != nil {
		return nil, "", err
	}
	var c spec.Cluster
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		if strings.Contains(err.Error(), "not found in type") {
			return nil, "", fmt.Errorf("spec: %w (either a typing error, or the spec comes from a newer PgFort: start that version again, or go back with its data by pgfort undo-update)", err)
		}
		return nil, "", fmt.Errorf("spec: %w", err)
	}
	c.ApplyDefaults()
	out, err := yaml.Marshal(&c)
	return &c, string(out), err
}

// ValidationReport combines topology findings and parameter checks.
type ValidationReport struct {
	Blocked  bool                 `json:"blocked"`
	Findings []spec.Finding       `json:"findings"`
	Params   []tune.Issue         `json:"params"`
	Memory   *tune.MemoryEstimate `json:"memory,omitempty"`
	// Servers checks every database server against its own hardware.
	Servers []sizing.ServerCheck `json:"servers,omitempty"`
}

func (s *Server) report(ctx context.Context, c *spec.Cluster) ValidationReport {
	rep := ValidationReport{Findings: append([]spec.Finding{}, c.Validate()...), Params: []tune.Issue{}}
	rep.Findings = append(rep.Findings, s.overlap(ctx, c)...)
	rep.Findings = append(rep.Findings, s.entryFindings(ctx, c)...)
	if _, ok := s.Compat.Find(c.PGMajor); !ok {
		rep.Findings = append(rep.Findings, spec.Finding{Severity: spec.Blocker, Rule: "compat", Message: fmt.Sprintf("PostgreSQL %d is not in compat.yaml", c.PGMajor)})
	}
	params, err := render.ClusterParameters(c)
	if err != nil {
		rep.Findings = append(rep.Findings, spec.Finding{Severity: spec.Blocker, Rule: "parameters", Message: err.Error()})
	} else {
		for lib, dbs := range c.PreloadNeeded(params["shared_preload_libraries"]) {
			rep.Findings = append(rep.Findings, spec.Finding{Severity: spec.Blocker, Rule: "extensions",
				Message: fmt.Sprintf("%s (databases %s) needs %s in shared_preload_libraries: enable it from the Extensions page, or add it under Settings, All parameters first (rolling restart)", lib, strings.Join(dbs, ", "), lib)})
		}
		if cat := s.Catalogs[c.PGMajor]; cat != nil {
			for k, v := range c.Parameters {
				if foreignParameter(cat, k) {
					rep.Params = append(rep.Params, tune.Issue{Level: tune.Warn, Param: k, Message: "belongs to an extension outside the parameter catalog; checked by PostgreSQL only"})
				} else if err := cat.Check(k, v); err != nil {
					rep.Params = append(rep.Params, tune.Issue{Level: tune.Blocker, Param: k, Message: err.Error()})
				}
			}
			for _, sv := range c.With(spec.RoleDB) {
				for k, v := range sv.Overrides {
					if err := cat.Check(k, v); err != nil {
						rep.Params = append(rep.Params, tune.Issue{Level: tune.Blocker, Param: k, Message: sv.Name + ": " + err.Error()})
					}
				}
			}
			for _, d := range c.DBRoleSettings {
				for k, v := range d.Parameters {
					p, known := cat.Params[k]
					switch {
					case !known:
						rep.Params = append(rep.Params, tune.Issue{Level: tune.Warn, Param: k, Message: d.Scope() + ": not in the parameter catalog; checked by PostgreSQL only"})
					case p.Context != "user" && p.Context != "superuser":
						rep.Params = append(rep.Params, tune.Issue{Level: tune.Blocker, Param: k, Message: d.Scope() + ": only user and superuser parameters can be set per database or role"})
					default:
						if err := cat.Check(k, v); err != nil {
							rep.Params = append(rep.Params, tune.Issue{Level: tune.Blocker, Param: k, Message: d.Scope() + ": " + err.Error()})
						}
					}
				}
			}
		}
		rep.Params = append(rep.Params, sizing.Validate(c, params)...)
		rep.Servers, _ = sizing.Check(c, sizing.SpecHardware(c))
		for i := range rep.Servers { // the tightest server that can become primary
			sc := &rep.Servers[i]
			if sc.Promotable && sc.Memory.RAM > 0 && (rep.Memory == nil || sc.Memory.Ratio > rep.Memory.Ratio) {
				rep.Memory = &sc.Memory
			}
		}
	}
	for _, s := range c.With(spec.RoleDB) {
		if _, err := render.NodeParameters(s); err != nil {
			rep.Findings = append(rep.Findings, spec.Finding{Severity: spec.Blocker, Rule: "overrides", Message: err.Error()})
		}
	}
	rep.Blocked = spec.Blocked(rep.Findings)
	for _, i := range rep.Params {
		if i.Level == tune.Blocker {
			rep.Blocked = true
		}
	}
	return rep
}

func (s *Server) validate(w http.ResponseWriter, r *http.Request) {
	c, _, err := parseSpec(r.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, s.report(r.Context(), c))
}

func (s *Server) tune(w http.ResponseWriter, r *http.Request) {
	ram, err := strconv.Atoi(r.URL.Query().Get("ram_mb"))
	if err != nil || ram <= 0 {
		writeErr(w, http.StatusBadRequest, errors.New("ram_mb is required"))
		return
	}
	p := tune.Starting(ram)
	e, _ := tune.EstimateMemory(p, ram)
	writeJSON(w, http.StatusOK, map[string]any{"parameters": p, "memory": e})
}

func (s *Server) listClusters(w http.ResponseWriter, r *http.Request) {
	l, err := s.visibleClusters(r)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if l == nil {
		l = []store.ClusterRow{}
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) getCluster(w http.ResponseWriter, r *http.Request) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := map[string]any{"name": row.Name, "spec": row.Spec, "version": row.Version, "updated_at": row.UpdatedAt}
	// 0: nothing was rolled out yet, or it is not known.
	if applied, err := s.appliedVersion(r.Context(), row.Name); err == nil {
		out["applied_version"] = applied
	}
	if c, _, err := parseSpec(strings.NewReader(row.Spec)); err == nil {
		out["pg_major"] = c.PGMajor
		out["servers"] = c.Servers
		out["spec_json"] = c
		head, tail := c.ManagedHBA()
		out["managed_hba"] = map[string][]string{"head": head, "tail": tail}
	}
	writeJSON(w, http.StatusOK, out)
}

// putCluster stores a new desired-state version. Headers:
// If-Match: <base version> (0 for create), X-PgFort-Reason: <why> (required).
func (s *Server) putCluster(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, text, err := parseSpec(r.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if c.Name != name {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("spec name %q does not match URL %q", c.Name, name))
		return
	}
	if prev, err := s.loadSpec(r.Context(), name); err == nil {
		if err := s.majorChange(r.Context(), prev, c); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
	}
	base, err := strconv.Atoi(strings.Trim(r.Header.Get("If-Match"), `"`))
	if err != nil {
		writeErr(w, http.StatusPreconditionRequired, errors.New("If-Match with the base version is required"))
		return
	}
	if p := principalOf(r); p != nil && !p.Can(PermConfigEdit) {
		prev, err := s.loadSpec(r.Context(), name)
		if err == nil {
			err = s.checkSpecAccess(r.Context(), p, prev, c)
		}
		if err != nil {
			writeAccessErr(w, err)
			return
		}
	}
	// Nobody takes their own way in away: the firewall drops SSH and this
	// panel from every address outside the admin networks.
	if from := operatorAddr(r); from != "" {
		if prev, err := s.loadSpec(r.Context(), name); err == nil && inNets(from, prev.Network.AdminNets) && !inNets(from, c.Network.AdminNets) {
			writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("you are connected from %s. This change takes that address out of the networks allowed to manage the cluster (%s), so its firewall would close this panel and SSH for you. Keep a network that holds your address, or make the change from a machine inside the networks that stay", from, strings.Join(c.Network.AdminNets, ", ")))
			return
		}
	}
	drFs, drText, code, err := s.prepareDRSpec(r.Context(), c, base)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if drText != "" {
		text = drText
	}
	rep := s.report(r.Context(), c)
	if len(drFs) > 0 {
		rep.Findings = append(rep.Findings, drFs...)
		rep.Blocked = rep.Blocked || spec.Blocked(drFs)
	}
	if rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	v, err := s.Store.PutCluster(r.Context(), name, text, base, actor(r), r.Header.Get("X-PgFort-Reason"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if err := s.storeSecretsFor(r.Context(), name, c); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": v, "report": rep})
}

func (s *Server) history(w http.ResponseWriter, r *http.Request) {
	h, err := s.Store.History(r.Context(), r.PathValue("name"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, h)
}

// PlanFile is one rendered file in a Plan (content is shown without secrets).
type PlanFile struct {
	Path    string   `json:"path"`
	Mode    string   `json:"mode"`
	Owner   string   `json:"owner"`
	SHA256  string   `json:"sha256"`
	Secrets []string `json:"secrets,omitempty"`
	Content string   `json:"content,omitempty"`
}

func (s *Server) plan(w http.ResponseWriter, r *http.Request) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	nodes, err := planFiles(c, r.URL.Query().Get("content") == "1")
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	dyn, _ := render.DynamicConfig(c)
	writeJSON(w, http.StatusOK, map[string]any{
		"cluster": c.Name, "version": row.Version, "report": s.report(r.Context(), c),
		"nodes": nodes, "dcs_patch": dyn,
	})
}

// planFiles lists the rendered files per server (content without secrets on request).
func planFiles(c *spec.Cluster, withContent bool) (map[string][]PlanFile, error) {
	files, err := render.Cluster(c)
	if err != nil {
		return nil, err
	}
	nodes := map[string][]PlanFile{}
	for node, fl := range files {
		for _, f := range fl {
			pf := PlanFile{Path: f.Path, Mode: fmt.Sprintf("%04o", f.Mode), Owner: fmt.Sprintf("%d:%d", f.UID, f.GID), SHA256: f.SHA256(), Secrets: render.SecretNames(f.Content)}
			if withContent {
				pf.Content = string(f.Content)
			}
			nodes[node] = append(nodes[node], pf)
		}
	}
	return nodes, nil
}

// preview is the wizard's review step (plan §8 step 10): validation, the
// spec with defaults, its YAML, and every rendered file, without storing anything.
func (s *Server) preview(w http.ResponseWriter, r *http.Request) {
	c, text, err := parseSpec(r.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// The wizard stores this text as version 1 of a new cluster.
	sizing.SetShm(c.Servers)
	if b, err := yaml.Marshal(c); err == nil {
		text = string(b)
	}
	out := map[string]any{"report": s.report(r.Context(), c), "spec": c, "yaml": text}
	if nodes, err := planFiles(c, r.URL.Query().Get("content") == "1"); err == nil {
		out["nodes"] = nodes
		dyn, _ := render.DynamicConfig(c)
		out["dcs_patch"] = dyn
	} else {
		out["render_error"] = err.Error()
	}
	ports := map[string][]int{}
	for _, sv := range c.Servers {
		ports[sv.Name] = c.PortsOn(sv)
	}
	out["ports"] = ports
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) getCatalog(w http.ResponseWriter, r *http.Request) {
	major, _ := strconv.Atoi(r.PathValue("major"))
	cat := s.Catalogs[major]
	if cat == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no catalog for PostgreSQL %d", major))
		return
	}
	q := strings.ToLower(r.URL.Query().Get("q"))
	if q == "" {
		writeJSON(w, http.StatusOK, cat)
		return
	}
	var out []catalog.Param
	for _, n := range cat.Names() {
		p := cat.Params[n]
		if strings.Contains(n, q) || strings.Contains(strings.ToLower(p.ShortDesc), q) {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) checkParam(w http.ResponseWriter, r *http.Request) {
	major, _ := strconv.Atoi(r.PathValue("major"))
	cat := s.Catalogs[major]
	if cat == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no catalog for PostgreSQL %d", major))
		return
	}
	var req struct{ Name, Value string }
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := cat.Check(req.Name, req.Value); err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"valid": false, "error": err.Error()})
		return
	}
	p := cat.Params[req.Name]
	writeJSON(w, http.StatusOK, map[string]any{
		"valid": true, "apply": p.Apply, "danger": p.Danger,
		"managed": p.Managed || render.Managed[req.Name],
	})
}

func writeStoreErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeErr(w, http.StatusNotFound, err)
	case errors.Is(err, store.ErrConflict), errors.Is(err, errUpgradeOpen):
		writeErr(w, http.StatusConflict, err)
	default:
		writeErr(w, http.StatusBadRequest, err)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
