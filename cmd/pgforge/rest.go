package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/version"
)

// Generic API commands (plan §17 item 7): every panel action has a CLI
// command. A restCmd names a route; its flags, query parameters, body,
// reason and If-Match handling come from the route's OpenAPI metadata
// (controller.Route), so a command cannot drift from the route it calls.
// `pgforge routes` lists every route with the command that covers it.

type restCmd struct {
	Use   string            // "cluster status"
	Route string            // "GET /api/v1/clusters/{name}/status"
	Fixed map[string]string // fixed path values ("action": "cancel")
}

var restCmds = []restCmd{
	{Use: "cluster list", Route: "GET /api/v1/clusters"},
	{Use: "cluster get", Route: "GET /api/v1/clusters/{name}"},
	{Use: "cluster put", Route: "PUT /api/v1/clusters/{name}"},
	{Use: "cluster remove-check", Route: "GET /api/v1/clusters/{name}/remove"},
	{Use: "cluster remove", Route: "POST /api/v1/clusters/{name}/remove"},
	{Use: "cluster removed", Route: "GET /api/v1/removed-clusters"},
	{Use: "cluster take-back", Route: "POST /api/v1/removed-clusters/{id}/take-back"},
	{Use: "cluster history", Route: "GET /api/v1/clusters/{name}/history"},
	{Use: "cluster plan", Route: "GET /api/v1/clusters/{name}/plan"},
	{Use: "cluster diff", Route: "GET /api/v1/clusters/{name}/diff"},
	{Use: "cluster validate", Route: "POST /api/v1/validate"},
	{Use: "cluster preview", Route: "POST /api/v1/preview"},
	{Use: "setup probe", Route: "POST /api/v1/setup/probe"},
	{Use: "setup propose", Route: "POST /api/v1/setup/propose"},
	{Use: "setup install", Route: "POST /api/v1/setup/install"},
	{Use: "node prepare", Route: "POST /api/v1/clusters/{name}/nodes/prepare"},
	{Use: "cluster status", Route: "GET /api/v1/clusters/{name}/status"},
	{Use: "cluster switchover", Route: "POST /api/v1/clusters/{name}/switchover"},
	{Use: "member move-wal", Route: "POST /api/v1/clusters/{name}/members/{member}/move-wal"},
	{Use: "member restart", Route: "POST /api/v1/clusters/{name}/members/{member}/restart"},
	{Use: "member reinit", Route: "POST /api/v1/clusters/{name}/members/{member}/reinit"},
	{Use: "job show", Route: "GET /api/v1/jobs/{id}"},
	{Use: "job list", Route: "GET /api/v1/clusters/{name}/jobs"},
	{Use: "job stop", Route: "POST /api/v1/clusters/{name}/jobs/{job}/stop"},
	{Use: "scheduled list", Route: "GET /api/v1/clusters/{name}/scheduled"},
	{Use: "scheduled cancel", Route: "DELETE /api/v1/clusters/{name}/scheduled/{id}"},
	{Use: "hba simulate", Route: "POST /api/v1/clusters/{name}/hba/simulate"},
	{Use: "drift show", Route: "GET /api/v1/clusters/{name}/drift"},
	{Use: "drift resolve", Route: "POST /api/v1/clusters/{name}/drift/resolve"},
	{Use: "config effective", Route: "GET /api/v1/clusters/{name}/effective"},
	{Use: "config tuning", Route: "GET /api/v1/clusters/{name}/tuning"},
	{Use: "replication show", Route: "GET /api/v1/clusters/{name}/replication"},
	{Use: "replication set", Route: "PUT /api/v1/clusters/{name}/replication"},
	{Use: "config suggestions", Route: "GET /api/v1/clusters/{name}/suggestions"},
	{Use: "activity list", Route: "GET /api/v1/clusters/{name}/activity"},
	{Use: "activity cancel", Route: "POST /api/v1/clusters/{name}/activity/{pid}/{action}", Fixed: map[string]string{"action": "cancel"}},
	{Use: "activity terminate", Route: "POST /api/v1/clusters/{name}/activity/{pid}/{action}", Fixed: map[string]string{"action": "terminate"}},
	{Use: "cluster take-newer", Route: "POST /api/v1/clusters/{name}/newer-version"},
	{Use: "wal free-reserve", Route: "DELETE /api/v1/clusters/{name}/wal/reserve"},
	{Use: "wal", Route: "GET /api/v1/clusters/{name}/wal"},
	{Use: "diskguard", Route: "GET /api/v1/clusters/{name}/diskguard"},
	{Use: "queries list", Route: "GET /api/v1/clusters/{name}/queries"},
	{Use: "queries reset", Route: "POST /api/v1/clusters/{name}/queries/reset"},
	{Use: "alerts all", Route: "GET /api/v1/alerts"},
	{Use: "alerts list", Route: "GET /api/v1/clusters/{name}/alerts"},
	{Use: "alerts rules", Route: "GET /api/v1/clusters/{name}/alerts/rules"},
	{Use: "logs search", Route: "GET /api/v1/clusters/{name}/logs"},
	{Use: "logs settings", Route: "PUT /api/v1/clusters/{name}/logs/settings"},
	{Use: "alerts settings", Route: "GET /api/v1/clusters/{name}/alerts/settings"},
	{Use: "alerts set", Route: "PUT /api/v1/clusters/{name}/alerts/settings"},
	{Use: "alerts test", Route: "POST /api/v1/clusters/{name}/alerts/test"},
	{Use: "silence list", Route: "GET /api/v1/clusters/{name}/silences"},
	{Use: "silence add", Route: "POST /api/v1/clusters/{name}/silences"},
	{Use: "silence end", Route: "DELETE /api/v1/clusters/{name}/silences/{id}"},
	{Use: "metrics", Route: "GET /api/v1/clusters/{name}/metrics"},
	{Use: "correlation list", Route: "GET /api/v1/clusters/{name}/correlation"},
	{Use: "correlation show", Route: "GET /api/v1/clusters/{name}/correlation/{job}"},
	{Use: "backup list", Route: "GET /api/v1/clusters/{name}/backups"},
	{Use: "backup space", Route: "GET /api/v1/clusters/{name}/backups/space"},
	{Use: "backup run", Route: "POST /api/v1/clusters/{name}/backups"},
	{Use: "logical list", Route: "GET /api/v1/clusters/{name}/logical"},
	{Use: "logical catalog", Route: "GET /api/v1/clusters/{name}/logical/catalog"},
	{Use: "logical backup", Route: "POST /api/v1/clusters/{name}/logical"},
	{Use: "logical cancel", Route: "POST /api/v1/clusters/{name}/logical/{server}/cancel"},
	{Use: "logical test", Route: "POST /api/v1/clusters/{name}/logical/{server}/{id}/test"},
	{Use: "logical restore", Route: "POST /api/v1/clusters/{name}/logical/{server}/{id}/restore"},
	{Use: "logical delete", Route: "DELETE /api/v1/clusters/{name}/logical/{server}/{id}"},
	{Use: "pitr status", Route: "GET /api/v1/clusters/{name}/pitr"},
	{Use: "pitr check", Route: "POST /api/v1/clusters/{name}/pitr/check"},
	{Use: "pitr side", Route: "POST /api/v1/clusters/{name}/pitr/side"},
	{Use: "pitr side-drop", Route: "DELETE /api/v1/clusters/{name}/pitr/side"},
	{Use: "pitr in-place", Route: "POST /api/v1/clusters/{name}/pitr/in-place"},
	{Use: "pitr approve", Route: "POST /api/v1/clusters/{name}/pitr/in-place/{id}/approve"},
	{Use: "pitr continue", Route: "POST /api/v1/clusters/{name}/pitr/in-place/{id}/continue"},
	{Use: "pitr cancel", Route: "DELETE /api/v1/clusters/{name}/pitr/in-place/{id}"},
	{Use: "restore-point", Route: "POST /api/v1/clusters/{name}/restore-points"},
	{Use: "objects list", Route: "GET /api/v1/clusters/{name}/objects"},
	{Use: "objects sync", Route: "POST /api/v1/clusters/{name}/objects/sync"},
	{Use: "objects drop", Route: "POST /api/v1/clusters/{name}/objects/drop"},
	{Use: "extension deps", Route: "GET /api/v1/clusters/{name}/extensions/deps"},
	{Use: "extension update", Route: "POST /api/v1/clusters/{name}/extensions/update"},
	{Use: "dbuser password", Route: "POST /api/v1/clusters/{name}/users/{user}/password"},
	{Use: "timescale show", Route: "GET /api/v1/clusters/{name}/timescale"},
	{Use: "timescale job", Route: "POST /api/v1/clusters/{name}/timescale/jobs/{id}"},
	{Use: "timescale op", Route: "POST /api/v1/clusters/{name}/timescale/ops"},
	{Use: "browser databases", Route: "GET /api/v1/clusters/{name}/browser/databases"},
	{Use: "browser tree", Route: "GET /api/v1/clusters/{name}/browser/tree"},
	{Use: "browser table", Route: "GET /api/v1/clusters/{name}/browser/table"},
	{Use: "browser chunks", Route: "GET /api/v1/clusters/{name}/browser/chunks"},
	{Use: "browser access", Route: "GET /api/v1/clusters/{name}/browser/access"},
	{Use: "browser set-access", Route: "PUT /api/v1/clusters/{name}/browser/access"},
	{Use: "browser report", Route: "GET /api/v1/clusters/{name}/browser/report"},
	{Use: "browser rows", Route: "POST /api/v1/clusters/{name}/browser/rows"},
	{Use: "browser query", Route: "POST /api/v1/clusters/{name}/browser/query"},
	{Use: "browser execute", Route: "POST /api/v1/clusters/{name}/browser/execute"},
	{Use: "browser edit", Route: "POST /api/v1/clusters/{name}/browser/edit"},
	{Use: "browser table-op", Route: "POST /api/v1/clusters/{name}/browser/table"},
	{Use: "browser compression", Route: "POST /api/v1/clusters/{name}/browser/compression"},
	{Use: "browser convert-plan", Route: "POST /api/v1/clusters/{name}/browser/convert/plan"},
	{Use: "browser convert", Route: "POST /api/v1/clusters/{name}/browser/convert"},
	{Use: "browser stop", Route: "POST /api/v1/clusters/{name}/browser/jobs/{job}/stop"},
	{Use: "timescale lifetime-preview", Route: "POST /api/v1/clusters/{name}/timescale/lifetime/preview"},
	{Use: "timescale lifetime", Route: "POST /api/v1/clusters/{name}/timescale/lifetime"},
	{Use: "storage", Route: "GET /api/v1/clusters/{name}/storage"},
	{Use: "migration list", Route: "GET /api/v1/clusters/{name}/migration"},
	{Use: "migration set", Route: "PUT /api/v1/clusters/{name}/migration/{source}"},
	{Use: "migration delete", Route: "DELETE /api/v1/clusters/{name}/migration/{source}"},
	{Use: "migration check", Route: "POST /api/v1/clusters/{name}/migration/{source}/check"},
	{Use: "migration trial", Route: "POST /api/v1/clusters/{name}/migration/{source}/trial"},
	{Use: "migration status", Route: "GET /api/v1/clusters/{name}/migration/{source}/copy"},
	{Use: "migration copy", Route: "POST /api/v1/clusters/{name}/migration/{source}/copy"},
	{Use: "migration action", Route: "POST /api/v1/clusters/{name}/migration/{source}/copy/action"},
	{Use: "template show", Route: "GET /api/v1/templates/{tname}"},
	{Use: "catalog show", Route: "GET /api/v1/catalog/{major}"},
	{Use: "catalog check", Route: "POST /api/v1/catalog/{major}/check"},
	{Use: "audit list", Route: "GET /api/v1/audit"},
	{Use: "audit export-status", Route: "GET /api/v1/audit/export"},
	{Use: "approval list", Route: "GET /api/v1/approvals"},
	{Use: "approval show", Route: "GET /api/v1/approvals/{id}"},
	{Use: "approval approve", Route: "POST /api/v1/approvals/{id}/approve"},
	{Use: "approval reject", Route: "POST /api/v1/approvals/{id}/reject"},
	{Use: "approval cancel", Route: "DELETE /api/v1/approvals/{id}"},
	{Use: "me", Route: "GET /api/v1/me"},
	{Use: "logout", Route: "POST /api/v1/logout"},
	{Use: "me password", Route: "POST /api/v1/me/password"},
	{Use: "me totp", Route: "POST /api/v1/me/totp"},
	{Use: "me totp-confirm", Route: "POST /api/v1/me/totp/confirm"},
	{Use: "me sessions", Route: "GET /api/v1/me/sessions"},
	{Use: "me token", Route: "POST /api/v1/me/tokens"},
	{Use: "me revoke", Route: "DELETE /api/v1/me/sessions/{id}"},
	{Use: "user list", Route: "GET /api/v1/users"},
	{Use: "user set", Route: "PUT /api/v1/users/{user}"},
	{Use: "user delete", Route: "DELETE /api/v1/users/{user}"},
	{Use: "user reset-totp", Route: "POST /api/v1/users/{user}/reset-totp"},
	{Use: "access list", Route: "GET /api/v1/clusters/{name}/access"},
	{Use: "access set", Route: "PUT /api/v1/clusters/{name}/access/{user}"},
	{Use: "access remove", Route: "DELETE /api/v1/clusters/{name}/access/{user}"},
	{Use: "session list", Route: "GET /api/v1/sessions"},
	{Use: "session revoke", Route: "DELETE /api/v1/sessions/{id}"},
	{Use: "setting get", Route: "GET /api/v1/settings/{setting}"},
	{Use: "setting set", Route: "PUT /api/v1/settings/{setting}"},
	{Use: "setting ldap-test", Route: "POST /api/v1/settings/ldap/test"},
	{Use: "gitops status", Route: "GET /api/v1/gitops"},
	{Use: "gitops poll", Route: "POST /api/v1/gitops/poll"},
	// Phase 3-4 features.
	{Use: "overview", Route: "GET /api/v1/overview"},
	{Use: "write-load", Route: "GET /api/v1/write-load"},
	{Use: "shared-address show", Route: "GET /api/v1/clusters/{name}/entry"},
	{Use: "shared-address set", Route: "PUT /api/v1/clusters/{name}/entry"},
	{Use: "move list", Route: "GET /api/v1/clusters/{name}/moves"},
	{Use: "move check", Route: "POST /api/v1/clusters/{name}/moves/check"},
	{Use: "move start", Route: "POST /api/v1/clusters/{name}/moves"},
	{Use: "move do", Route: "POST /api/v1/clusters/{name}/moves/{database}"},
	{Use: "readiness", Route: "GET /api/v1/clusters/{name}/readiness"},
	{Use: "template sync", Route: "GET /api/v1/templates/{tname}/sync"},
	{Use: "template share", Route: "PUT /api/v1/templates/{tname}/shared"},
	{Use: "template plan", Route: "POST /api/v1/templates/{tname}/plan"},
	{Use: "controller backups", Route: "GET /api/v1/controller/backups"},
	{Use: "controller backup-now", Route: "POST /api/v1/controller/backups"},
	{Use: "controller backup-get", Route: "GET /api/v1/controller/backups/{file}"},
	{Use: "controller recovery-key", Route: "POST /api/v1/controller/recovery-key"},
	{Use: "secret list", Route: "GET /api/v1/clusters/{name}/secrets"},
	{Use: "secret rotate", Route: "POST /api/v1/clusters/{name}/secrets/{secret}/rotate"},
	{Use: "cert list", Route: "GET /api/v1/clusters/{name}/certs"},
	{Use: "cert reissue", Route: "POST /api/v1/clusters/{name}/certs/reissue"},
	{Use: "cert rescue", Route: "POST /api/v1/clusters/{name}/certs/rescue"},
	{Use: "planned-stop show", Route: "GET /api/v1/clusters/{name}/planned-stop"},
	{Use: "planned-stop check", Route: "POST /api/v1/clusters/{name}/planned-stop/check"},
	{Use: "planned-stop start", Route: "POST /api/v1/clusters/{name}/planned-stop"},
	{Use: "planned-stop end", Route: "DELETE /api/v1/clusters/{name}/planned-stop"},
	{Use: "maintenance set", Route: "PUT /api/v1/clusters/{name}/maintenance"},
	{Use: "backup repo2-credentials", Route: "PUT /api/v1/clusters/{name}/backups/repo2/credentials"},
	{Use: "bundle show", Route: "GET /api/v1/bundles/{id}"},
	{Use: "bundle delete", Route: "DELETE /api/v1/bundles/{id}"},
	{Use: "registry images", Route: "GET /api/v1/registry/images"},
	{Use: "registry trust", Route: "POST /api/v1/registry/images/trust"},
	{Use: "registry delete", Route: "DELETE /api/v1/registry/images"},
	{Use: "registry retention", Route: "POST /api/v1/registry/retention"},
	{Use: "registry gc", Route: "POST /api/v1/registry/gc"},
	{Use: "registry consumers", Route: "GET /api/v1/registry/consumers"},
	{Use: "registry consumer-set", Route: "PUT /api/v1/registry/consumers/{consumer}"},
	{Use: "registry consumer-delete", Route: "DELETE /api/v1/registry/consumers/{consumer}"},
	{Use: "drill list", Route: "GET /api/v1/clusters/{name}/drills"},
	{Use: "drill start", Route: "POST /api/v1/clusters/{name}/drills"},
	{Use: "drill stop", Route: "POST /api/v1/clusters/{name}/drills/stop"},
	{Use: "drill show", Route: "GET /api/v1/clusters/{name}/drills/{id}"},
	{Use: "drill export", Route: "GET /api/v1/clusters/{name}/drills/{id}/export"},
	{Use: "dr status", Route: "GET /api/v1/clusters/{name}/dr"},
	{Use: "dr sync", Route: "POST /api/v1/clusters/{name}/dr/sync"},
	{Use: "dr promote", Route: "POST /api/v1/clusters/{name}/dr/promote"},
	{Use: "dr switchover", Route: "POST /api/v1/clusters/{name}/dr/switchover"},
	{Use: "dr replaced", Route: "POST /api/v1/clusters/{name}/dr/replaced"},
	{Use: "dr space", Route: "GET /api/v1/clusters/{name}/dr/space"},
	{Use: "dr drop-copy", Route: "POST /api/v1/clusters/{name}/dr/drop-copy"},
	{Use: "dr finish", Route: "POST /api/v1/clusters/{name}/dr/finish"},
	{Use: "dr failback", Route: "POST /api/v1/clusters/{name}/dr/failback"},
	{Use: "dr rebuild", Route: "POST /api/v1/clusters/{name}/dr/rebuild"},
	{Use: "dr drills", Route: "GET /api/v1/clusters/{name}/dr/drills"},
	{Use: "dr drill", Route: "POST /api/v1/clusters/{name}/dr/drills"},
	{Use: "dr drill-show", Route: "GET /api/v1/clusters/{name}/dr/drills/{id}"},
}

// handRoutes are covered by hand-written commands.
var handRoutes = map[string]string{
	"POST /api/v1/login":                                "login",
	"GET /api/v1/compat":                                "compat check (offline)",
	"GET /api/v1/tune":                                  "tune (offline)",
	"POST /api/v1/clusters/{name}/apply":                "apply",
	"POST /api/v1/clusters/{name}/config/plan":          "config plan",
	"POST /api/v1/clusters/{name}/config/apply":         "config set|rollback",
	"POST /api/v1/clusters/{name}/restart":              "restart",
	"GET /api/v1/clusters/{name}/export":                "export",
	"GET /api/v1/clusters/{name}/nodes":                 "node list",
	"POST /api/v1/clusters/{name}/nodes":                "node add",
	"DELETE /api/v1/clusters/{name}/nodes/{node}":       "node remove",
	"POST /api/v1/clusters/{name}/nodes/{node}/replace": "node replace",
	"PUT /api/v1/clusters/{name}/etcd":                  "etcd set",
	"GET /api/v1/templates":                             "template list",
	"PUT /api/v1/templates/{tname}":                     "template save",
	"DELETE /api/v1/templates/{tname}":                  "template delete",
	"GET /api/v1/templates/{tname}/export":              "template export",
	"POST /api/v1/templates/import":                     "template import",
	"GET /api/v1/openapi.json":                          "openapi",
	"POST /api/v1/gitops/plan":                          "gitops plan|apply",
	"GET /healthz":                                      "api GET /healthz",
	"GET /api/v1/clusters/{name}/prometheus/{path...}":  "api GET /api/v1/clusters/NAME/prometheus/api/v1/query?query=...",
	"GET /metrics":                                      "api GET /metrics",
	"GET /runbooks/":                                    "api GET /runbooks/index.json",
	"GET /api/v1/bundles":                               "bundle list",
	"POST /api/v1/bundles":                              "bundle upload",
	"PUT /api/v1/bundles/{id}/data":                     "bundle upload",
	"POST /api/v1/bundles/{id}/verify":                  "bundle upload",
	"POST /api/v1/bundles/{id}/push":                    "bundle upload -push",
	"GET /api/v1/clusters/{name}/extensions":            "extension list",
	"POST /api/v1/clusters/{name}/extensions":           "extension add",
	"POST /api/v1/clusters/{name}/extensions/remove":    "extension remove",
	"GET /api/v1/clusters/{name}/extensions/search":     "extension search",
	"GET /api/v1/clusters/{name}/extensions/profile":    "extension profile",
	"POST /api/v1/extensions/images":                    "extension build",
	"GET /api/v1/extensions/sources":                    "extension sources",
	"PUT /api/v1/extensions/sources":                    "extension sources",
	"GET /api/v1/clusters/{name}/update":                "update plan",
	"POST /api/v1/clusters/{name}/update":               "update run",
	"GET /api/v1/clusters/{name}/update/status":         "update status",
	"GET /api/v1/clusters/{name}/update/extensions":     "update extensions",
	"POST /api/v1/clusters/{name}/update/extensions":    "update extensions -run",
	"GET /api/v1/clusters/{name}/upgrade":               "upgrade plan",
	"POST /api/v1/clusters/{name}/upgrade/rehearse":     "upgrade rehearse",
	"POST /api/v1/clusters/{name}/upgrade":              "upgrade run",
	"DELETE /api/v1/clusters/{name}/upgrade":            "upgrade drop",
	"POST /api/v1/clusters/{name}/upgrade/continue":     "upgrade continue",
	"POST /api/v1/clusters/{name}/upgrade/undo":         "upgrade undo",
	"POST /api/v1/clusters/{name}/upgrade/finalize":     "upgrade finalize",
	"POST /api/v1/clusters/{name}/upgrade/rollback":     "upgrade rollback",
	"POST /api/v1/controller/restore":                   "restore (on the server)",
	"GET /api/v1/controller/ha":                         "controller status",
	"POST /api/v1/controller/standbys":                  "controller standby add",
	"DELETE /api/v1/controller/standbys/{sname}":        "controller standby remove",
	"POST /api/v1/controller/replica":                   "controller standby sync (on the standby)",
	"POST /api/v1/controller/demote":                    "controller promote (on the standby)",
}

// pathFlag names the flag of a path parameter (-server is the controller).
var pathFlag = map[string]string{"name": "cluster", "tname": "template", "server": "store"}

var pathVar = regexp.MustCompile(`\{([^}]+)\}`)

// findRest matches the first one or two arguments to a command.
func findRest(args []string) (*restCmd, []string) {
	for n := 2; n >= 1; n-- {
		if len(args) < n {
			continue
		}
		use := strings.Join(args[:n], " ")
		for i := range restCmds {
			if restCmds[i].Use == use {
				return &restCmds[i], args[n:]
			}
		}
	}
	return nil, nil
}

// run executes a generic command.
func (rc *restCmd) run(args []string) error {
	meta, ok := controller.Route(rc.Route)
	if !ok {
		return fmt.Errorf("%s is not a documented route", rc.Route)
	}
	method, path, _ := strings.Cut(rc.Route, " ")
	fs := flag.NewFlagSet(rc.Use, flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "pgforge %s: %s\n  %s\n\n", rc.Use, meta.Summary, rc.Route)
		if meta.Body != "" {
			fmt.Fprintf(os.Stderr, "Body: %s\n  from -d JSON, -d @FILE, -d - (stdin), or key=value / key:=JSON arguments\n\n", meta.Body)
		}
		fs.PrintDefaults()
	}
	api := newAPIFlags(fs)
	pathVals := map[string]*string{}
	for _, m := range pathVar.FindAllStringSubmatch(path, -1) {
		v := m[1]
		if _, fixed := rc.Fixed[v]; fixed {
			continue
		}
		f := v
		if pf, ok := pathFlag[v]; ok {
			f = pf
		}
		pathVals[v] = fs.String(f, "", strings.ReplaceAll(f, "_", " ")+" (required)")
	}
	queryVals := map[string]*string{}
	for _, q := range meta.Query {
		name := strings.TrimSuffix(q, "!")
		if fs.Lookup(name) != nil {
			name = "q-" + name // a query parameter named like a path flag
		}
		help := "query parameter " + strings.TrimSuffix(q, "!")
		if strings.HasSuffix(q, "!") {
			help += " (required)"
		}
		queryVals[strings.TrimSuffix(q, "!")] = fs.String(name, "", help)
	}
	var reason *string
	if method != http.MethodGet && !meta.Public {
		help := "why (goes to the audit log)"
		if meta.Reason {
			help += " (required)"
		}
		reason = fs.String("reason", "", help)
	}
	ifMatch := -1
	if meta.IfMatch {
		fs.IntVar(&ifMatch, "if-match", -1, "base version (0 creates); default: the current version for cluster put")
	}
	var dryRun *bool
	if meta.DryRun {
		dryRun = fs.Bool("dry-run", false, "plan and validate only")
	}
	var data, file *string
	switch {
	case meta.YAML:
		file = fs.String("f", "", "cluster spec file (YAML or JSON; - for stdin)")
	case meta.Body != "":
		data = fs.String("d", "", "JSON body, @FILE or - for stdin")
	}
	out := fs.String("o", "", "write the answer to this file")
	noFollow := new(bool)
	if meta.Job {
		noFollow = fs.Bool("no-follow", false, "do not follow the started job")
	}
	pos := parseInterleaved(fs, args)

	u := path
	for _, m := range pathVar.FindAllStringSubmatch(path, -1) {
		v, ok := rc.Fixed[m[1]]
		if !ok {
			v = *pathVals[m[1]]
		}
		if v == "" {
			f := m[1]
			if pf, ok := pathFlag[f]; ok {
				f = pf
			}
			return fmt.Errorf("-%s is required", f)
		}
		u = strings.Replace(u, m[0], url.PathEscape(v), 1)
	}
	q := url.Values{}
	for _, name := range meta.Query {
		req := strings.HasSuffix(name, "!")
		name = strings.TrimSuffix(name, "!")
		if v := *queryVals[name]; v != "" {
			q.Set(name, v)
		} else if req {
			return fmt.Errorf("query parameter %s is required", name)
		}
	}
	if dryRun != nil && *dryRun {
		q.Set("dry_run", "1")
	}
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	hdr := map[string]string{}
	if reason != nil && *reason != "" {
		hdr["X-PGForge-Reason"] = *reason
	} else if meta.Reason && (dryRun == nil || !*dryRun) {
		return errors.New("-reason is required")
	}

	var body any
	switch {
	case file != nil:
		if *file == "" {
			return errors.New("-f FILE is required")
		}
		b, err := readArg(*file)
		if err != nil {
			return err
		}
		body = b
	case data != nil:
		b, err := jsonBody(*data, pos)
		if err != nil {
			return err
		}
		if b != nil {
			body = json.RawMessage(b)
		} else if strings.HasPrefix(meta.Body, "`{") || meta.Body == "JSON" {
			body = json.RawMessage("{}")
		}
		pos = nil
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(pos, " "))
	}
	if meta.IfMatch {
		if ifMatch < 0 && rc.Use == "cluster put" {
			var cur struct{ Version int }
			err := api.call(http.MethodGet, u, nil, nil, &cur)
			if err != nil && !strings.Contains(err.Error(), "HTTP 404") {
				return err
			}
			ifMatch = cur.Version
		}
		if ifMatch < 0 {
			return errors.New("-if-match VERSION is required")
		}
		hdr["If-Match"] = strconv.Itoa(ifMatch)
	}

	var raw []byte
	if err := api.call(method, u, hdr, body, &raw); err != nil {
		return err
	}
	if meta.Job && !*noFollow {
		var j struct{ Job string }
		if json.Unmarshal(raw, &j) == nil && j.Job != "" {
			fmt.Fprintf(os.Stderr, "job %s started\n", j.Job)
			return api.follow(j.Job)
		}
	}
	return writeAnswer(raw, *out, meta.Text == "")
}

// writeAnswer prints an answer, indenting JSON.
func writeAnswer(raw []byte, path string, isJSON bool) error {
	if isJSON && len(bytes.TrimSpace(raw)) > 0 {
		var buf bytes.Buffer
		if json.Indent(&buf, raw, "", "  ") == nil {
			raw = buf.Bytes()
		}
	}
	if path != "" {
		return os.WriteFile(path, raw, 0o600)
	}
	_, err := os.Stdout.Write(raw)
	return err
}

func readArg(v string) ([]byte, error) {
	if v == "-" {
		return io.ReadAll(os.Stdin)
	}
	return os.ReadFile(v)
}

// jsonBody builds a JSON body from -d (JSON, @FILE or -) and key=value or
// key:=JSON arguments; nil when neither is given.
func jsonBody(d string, kv []string) ([]byte, error) {
	obj := map[string]json.RawMessage{}
	switch {
	case d == "":
	case d == "-" || strings.HasPrefix(d, "@"):
		b, err := readArg(strings.TrimPrefix(d, "@"))
		if err != nil {
			return nil, err
		}
		d = string(b)
		fallthrough
	default:
		if len(kv) == 0 {
			if !json.Valid([]byte(d)) {
				return nil, errors.New("-d is not valid JSON")
			}
			return []byte(d), nil
		}
		if err := json.Unmarshal([]byte(d), &obj); err != nil {
			return nil, fmt.Errorf("-d must be a JSON object to add key=value arguments: %w", err)
		}
	}
	if d == "" && len(kv) == 0 {
		return nil, nil
	}
	for _, a := range kv {
		if k, v, ok := strings.Cut(a, ":="); ok && !strings.Contains(k, "=") {
			if !json.Valid([]byte(v)) {
				return nil, fmt.Errorf("%s: not valid JSON", a)
			}
			obj[k] = json.RawMessage(v)
			continue
		}
		k, v, ok := strings.Cut(a, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("expected key=value or key:=JSON, got %q", a)
		}
		b, _ := json.Marshal(v)
		obj[k] = b
	}
	return json.Marshal(obj)
}

// cmdAPI sends any request: pgforge api METHOD PATH [-d BODY] [-reason R].
func cmdAPI(args []string) error {
	fs := flag.NewFlagSet("api", flag.ExitOnError)
	api := newAPIFlags(fs)
	data := fs.String("d", "", "body: JSON, @FILE or - for stdin (a YAML file is sent as application/yaml)")
	reason := fs.String("reason", "", "X-PGForge-Reason")
	ifMatch := fs.String("if-match", "", "If-Match")
	out := fs.String("o", "", "write the answer to this file")
	pos := parseInterleaved(fs, args)
	if len(pos) < 2 {
		return errors.New("usage: pgforge api METHOD PATH [key=value ...] [-d BODY] [-reason R] [-if-match N]")
	}
	method, path := strings.ToUpper(pos[0]), pos[1]
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	hdr := map[string]string{}
	if *reason != "" {
		hdr["X-PGForge-Reason"] = *reason
	}
	if *ifMatch != "" {
		hdr["If-Match"] = *ifMatch
	}
	var body any
	if strings.HasPrefix(*data, "@") && (strings.HasSuffix(*data, ".yaml") || strings.HasSuffix(*data, ".yml")) {
		b, err := os.ReadFile((*data)[1:])
		if err != nil {
			return err
		}
		body = b
	} else if b, err := jsonBody(*data, pos[2:]); err != nil {
		return err
	} else if b != nil {
		body = json.RawMessage(b)
	}
	var raw []byte
	if err := api.call(method, path, hdr, body, &raw); err != nil {
		return err
	}
	return writeAnswer(raw, *out, json.Valid(raw))
}

// cliCoverage maps every documented route to the command that calls it.
func cliCoverage() map[string]string {
	out := map[string]string{}
	for k, v := range handRoutes {
		out[k] = v
	}
	for _, rc := range restCmds {
		if prev, ok := out[rc.Route]; ok {
			out[rc.Route] = prev + ", " + rc.Use
		} else {
			out[rc.Route] = rc.Use
		}
	}
	return out
}

// cmdRoutes prints every route with its permission and CLI command.
func cmdRoutes(args []string) error {
	fs := flag.NewFlagSet("routes", flag.ExitOnError)
	gaps := fs.Bool("gaps", false, "only routes without a CLI command")
	fs.Parse(args)
	cov := cliCoverage()
	routes := controller.APIRoutes()
	sort.Strings(routes)
	missing := 0
	for _, r := range routes {
		c, ok := cov[r]
		if !ok {
			c = "(none: pgforge api)"
			missing++
		} else if *gaps {
			continue
		}
		perm := controller.RoutePermission(r)
		if perm == "" {
			perm = "public"
		}
		fmt.Printf("%-62s %-13s %s\n", r, perm, c)
	}
	if missing > 0 {
		return fmt.Errorf("%d routes have no CLI command", missing)
	}
	return nil
}

// cmdLogin signs in and prints a session bearer value for PGFORGE_TOKEN.
func cmdLogin(args []string) error {
	fs := flag.NewFlagSet("login", flag.ExitOnError)
	api := newAPIFlags(fs)
	user := fs.String("user", os.Getenv("USER"), "user name")
	code := fs.String("code", "", "TOTP code")
	fs.Parse(args)
	pw := os.Getenv("PGFORGE_PASSWORD")
	if pw == "" {
		// From stdin (or PGFORGE_PASSWORD), never argv.
		fmt.Fprint(os.Stderr, "password: ")
		line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
		pw = strings.TrimRight(line, "\r\n")
	}
	var res struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
		Role      string `json:"role"`
	}
	if err := api.call(http.MethodPost, "/api/v1/login", nil, map[string]string{"user": *user, "password": pw, "code": *code}, &res); err != nil {
		if strings.Contains(err.Error(), "totp_required") {
			return errors.New("a TOTP code is needed: add -code NNNNNN")
		}
		return err
	}
	fmt.Fprintf(os.Stderr, "signed in as %s (%s) until %s; export the value below as PGFORGE_TOKEN\n", *user, res.Role, res.ExpiresAt)
	fmt.Println(res.Token)
	return nil
}

// cmdOpenAPI prints the OpenAPI document of this build (no controller
// needed), or with -remote the one a running controller serves.
func cmdOpenAPI(args []string) error {
	fs := flag.NewFlagSet("openapi", flag.ExitOnError)
	api := newAPIFlags(fs)
	remote := fs.Bool("remote", false, "fetch /api/v1/openapi.json from the controller")
	out := fs.String("o", "", "write to this file")
	fs.Parse(args)
	var raw []byte
	if *remote {
		if err := api.call(http.MethodGet, "/api/v1/openapi.json", nil, nil, &raw); err != nil {
			return err
		}
	} else {
		var err error
		if raw, err = json.Marshal(controller.OpenAPI(version.Version)); err != nil {
			return err
		}
	}
	return writeAnswer(raw, *out, true)
}
