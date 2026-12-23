// Command pgforge is the PGForge controller and operator CLI.
//
//	pgforge serve            run the controller (UI/API)
//	pgforge validate         check a cluster spec against the plan's hard rules
//	pgforge render           render every /app file of a cluster spec
//	pgforge tune             RAM-based PostgreSQL starting values (plan §10)
//	pgforge compat check     validate compat.yaml / a host OS
//	pgforge keys seal        seal the master key with a passphrase
//	pgforge ca init|issue    internal certificate authority
//	pgforge catalog gen|build  parameter catalog from pg_settings
//	pgforge bundle keygen|build|verify  signed offline bundle (plan §13)
//	pgforge node|etcd         node and etcd membership changes (plan §11.25)
//	pgforge backup-controller|restore   controller backup and restore (plan §11.15)
//	pgforge adopt            rebuild a cluster's desired state from its nodes
//	pgforge update            rolling image update from a bundle (plan §11.22)
//	pgforge controller standby|promote|demote|status  warm standby controller (plan §11.15)
//	pgforge gitops plan|apply  cluster.yaml files from git (plan §17 item 7)
//	pgforge routes|api|openapi  the public API; every route has a command
package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/sizing"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/standards"
	"github.com/nos486/pgforge/internal/store"
	"github.com/nos486/pgforge/internal/tune"
	"github.com/nos486/pgforge/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	args := os.Args[2:]
	if rc, rest := findRest(os.Args[1:]); rc != nil {
		if err := rc.run(rest); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		return
	}
	switch os.Args[1] {
	case "serve":
		err = cmdServe(args)
	case "validate":
		err = cmdValidate(args)
	case "render":
		err = cmdRender(args)
	case "tune":
		err = cmdTune(args)
	case "standards":
		err = cmdStandards(args)
	case "bootstrap":
		err = cmdBootstrap(args)
	case "apply":
		err = cmdApply(args)
	case "config":
		err = cmdConfig(args)
	case "restart":
		err = cmdRestart(args)
	case "node":
		err = cmdNode(args)
	case "etcd":
		err = cmdEtcd(args)
	case "upgrade":
		err = cmdUpgrade(args)
	case "admin":
		err = cmdAdmin(args)
	case "extension":
		err = cmdExtension(args)
	case "update":
		err = cmdUpdate(args)
	case "controller":
		err = cmdController(args)
	case "template":
		err = cmdTemplate(args)
	case "export":
		err = cmdExport(args)
	case "compat":
		err = cmdCompat(args)
	case "keys":
		err = cmdKeys(args)
	case "ca":
		err = cmdCA(args)
	case "catalog":
		err = cmdCatalog(args)
	case "bundle":
		err = cmdBundle(args)
	case "backup-controller":
		err = cmdBackupController(args)
	case "restore":
		err = cmdRestore(args)
	case "undo-update":
		err = cmdUndoUpdate(args)
	case "adopt":
		err = cmdAdopt(args)
	case "gitops":
		err = cmdGitOps(args)
	case "api":
		err = cmdAPI(args)
	case "routes":
		err = cmdRoutes(args)
	case "login":
		err = cmdLogin(args)
	case "openapi":
		err = cmdOpenAPI(args)
	case "version", "--version", "-v":
		fmt.Printf("pgforge %s (%s)\n", version.Version, version.Commit)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `PGForge: offline PostgreSQL HA platform

Usage: pgforge <command> [flags]

Commands:
  serve                     run the controller API and UI
  validate -f spec.yaml     check a cluster spec (topology rules, parameters, memory)
  render -f spec.yaml -o DIR [-server NAME]
                            render the /app files of every server
  tune -ram-mb N            RAM-based PostgreSQL starting values
  standards -f spec.yaml -o DIR [-server NAME] [-rhel] [-selinux]
                            render the host Standards step (sysctl, THP, chrony, ...) and apply.sh
  bootstrap -f spec.yaml -ssh-key KEY [-ca DIR] [-ssh-user U] [-server NAME] [-force] [-new-host-key]
                            over SSH: prerequisites, Standards step, certificates, agent
  apply -cluster NAME -reason TEXT [-version N]
                            roll a stored version out through the agents and follow it
  config plan|set -cluster NAME [-node SERVER] [-reason TEXT] [-restart-now] name=value ...
                            change PostgreSQL parameters (empty value = remove)
  config rollback -cluster NAME -to VERSION -reason TEXT
  config plan|set -cluster NAME -template T [name=value ...]
                            plan or apply a stored parameter template
  node list -cluster NAME
  node add -cluster NAME -name N -ip IP -roles db[,lb] -reason TEXT [-ram-mb N -cpus N]
           [-nofailover-until-synced] [-ssh-key KEY -ca DIR] [-dry-run]
  node remove -cluster NAME -name N -reason TEXT [-wipe] [-dry-run]
  node replace -cluster NAME -name N [-ip NEW] -reason TEXT [-ssh-key KEY -ca DIR] [-dry-run]
                            add, remove or rebuild a node (plan §11.25)
  etcd set -cluster NAME -members a,b,c[,d,e] -reason TEXT [-dry-run]
                            etcd membership, one member at a time (plan §11.12)
  upgrade plan|rehearse|run|continue|undo|finalize|rollback|drop -cluster NAME [-to MAJOR] [-without NODE,...] [-reason TEXT]
           [-bridge-image IMG] [-image IMG] [-keep-replica NODE]
                            PostgreSQL major upgrade: plan, rehearsal on a backup
                            copy, cut-over (four-eyes), finalize or rollback
  admin users|user|bootstrap-token -data DIR
                            on the controller host: list users; create or change a
                            user (-name N -role R [-disable] [-reset-totp]; password
                            from stdin or PGFORGE_PASSWORD); bootstrap-token on|off
  template list
  template save NAME -cluster C -reason TEXT [-description D] [-replace VERSION]
  template export NAME [-o FILE]          signed YAML
  template import FILE -reason TEXT [-name N] [-allow-foreign] [-replace VERSION]
  template delete NAME -reason TEXT
  export -cluster NAME [-version N] [-o FILE]
                            the stored desired state as cluster.yaml (no secrets)
  restart -cluster NAME -reason TEXT [-all] [-primary-first]
                            rolling restart of members with a pending restart
                            (apply, config and restart talk to the controller:
                            -server URL -token T -cacert FILE, or PGFORGE_SERVER/TOKEN/CACERT)
  compat check [-f compat.yaml] [-os ID -os-version V -arch A]
  keys status|seal|change-passphrase -data DIR
                            seal the master key with a passphrase (unseal at start)
  ca init -dir DIR          create the internal CA
  ca issue -dir DIR -cn NAME [-ip IP,...] [-dns N,...] [-usage server|client|both] -out PREFIX
  catalog gen -image IMG -o FILE     dump pg_settings from an image and build the catalog
  catalog build -dump FILE -o FILE   build the catalog from a pg_settings dump
  bundle keygen -out PREFIX
  bundle build -key FILE -o FILE [flags]
  bundle verify -pub FILE[,FILE] [-extract DIR] BUNDLE|PARTS...
  bundle install-images [-data DIR] [-registry URL] BUNDLE_DIR   (the installer uses it)
  backup-controller keygen -out PREFIX    recovery key pair (keep PREFIX.key offline)
  backup-controller [-data DIR] [-recipient PUB | -passphrase-file F] [-o FILE]
                            encrypted archive of the controller state, keys, CA and config
  backup-controller list [-dir DIR] | verify -key KEY ARCHIVE
  restore [-data DIR] [-config DIR] -key KEY|-passphrase-file F [-force] ARCHIVE
  undo-update [-data DIR] [-to VERSION] [-yes]   put back the database copy from before the last update
                            rebuild the controller state from an archive (controller stopped)
  adopt -hosts IP[,IP] -ssh-key KEY -reason TEXT [-dry-run] [-cluster C] [-from NODE]
                            rebuild a cluster's desired state and secrets from its nodes
  bundle upload -reason TEXT [-push] [-id ID] BUNDLE
                            upload to the controller in chunks (resumable), verify, push the images
  bundle list               bundles stored on the controller
  extension list|search -cluster NAME [TEXT]
  extension add -cluster NAME -reason TEXT [-db DB,DB] [-dry-run] [-package P] [-preload LIB] [-upgrade] EXTENSION
                            enable an extension: finds, downloads and rolls out what the
                            image lacks, preloads its library, and creates it
  extension remove -cluster NAME -reason TEXT [-db DB,DB] [-cascade] [-purge] EXTENSION
  extension upload -reason TEXT [-pg MAJOR] FILE    a .deb, or an archive of .deb or extension files
  extension profile -cluster NAME -o FILE           without internet on the controller: take this
  extension fetch -profile FILE -o FILE EXTENSION ...   file to a machine that has it, fetch, upload
  extension build -base IMAGE -pg MAJOR -reason TEXT EXTENSION ...   an image for a major upgrade
  extension sources [-off | -on] [-proxy URL] [-mirror NAME=URL,...]
  update plan|run -cluster NAME -bundle ID [-agents-only] | -to-version N | -resume [-ack-collation] [-reason TEXT]
                            rolling image update: replicas, switchover, old primary (plan §11.22)
  update status -cluster NAME        which service on which node runs an older image
  update extensions -cluster NAME [-run -reason TEXT] [-restore-point NAME]
                            ALTER EXTENSION ... UPDATE after every node runs the new image
  controller standby init -data DIR -name N -primary URL -cacert CA [-registry-source URL] [-force]
                            on the standby host: key pair, replication token, registration file
  controller standby add -f standby-registration.json -reason TEXT | remove -name N -reason TEXT | list
                            on (or against) the active controller (four-eyes for add)
  controller standby sync -data DIR [-registry]   pull (and mirror) once now
  controller status [-data DIR]                   role, epoch, standbys or the last pull
  controller promote -data DIR -reason TEXT -confirm-old-stopped -confirm-address-moved -confirm-loss
                     [-skip-demote] [-dry-run]    make this standby the active controller
  controller demote -data DIR -reason TEXT        fence a stopped controller (read-only)
  controller activate -data DIR -reason TEXT -confirm-other-stopped
                                                  make a fenced controller active again when its successor is gone
  gitops plan -dir DIR [-format text|markdown|json] [-o FILE] [-detailed-exitcode]
  gitops apply -dir DIR -reason TEXT [-cluster a,b] [-store-only] [-no-follow]
                            plan or store and roll out the cluster.yaml / *.cluster.yaml
                            files of a git checkout; the plan suits a merge request comment
  gitops status|poll        the controller's own poller of a local git repository
  login -user U [-code N]   sign in; prints a session value for PGFORGE_TOKEN
                            (password from stdin or PGFORGE_PASSWORD)
  routes [-gaps]            every API route with its permission and CLI command
  api METHOD PATH [key=value ...] [-d JSON|@FILE] [-reason R] [-if-match N]
                            any API request
  openapi [-remote] [-o FILE]  the OpenAPI 3.1 document of the API
  <group> <action> -h       the API commands below take their flags from the route:
    cluster list|get|put|history|plan|diff|validate|preview|status|switchover
    member restart|reinit     job show       scheduled list|cancel   hba simulate
    drift show|resolve        config effective|suggestions|tuning
    replication show|set
    activity list|cancel|terminate   wal [free-reserve]   diskguard   metrics
    queries list|reset        correlation list|show
    backup list|run           pitr status|check|side|side-drop|in-place|approve|continue|cancel
    logical list|catalog|backup|test|restore|delete|cancel   (tables and databases)
    restore-point             objects list|sync|drop   extension deps|update
    dbuser password           timescale show|job|op    template show
    catalog show|check        audit list|export-status
    approval list|show|approve|reject|cancel
    me [password|totp|totp-confirm|sessions|token|revoke]   logout
    user list|set|delete|reset-totp   session list|revoke   setting get|set|ldap-test
    overview                  template sync|share|plan   controller backups|backup-now|backup-get|recovery-key
    secret list|rotate        cert list|reissue          backup repo2-credentials
    bundle show|delete        registry images|trust|delete|retention|gc|consumers|consumer-set|consumer-delete
    drill list|start|stop|show|export
    dr status|sync|promote|switchover|failback|rebuild|drills|drill|drill-show
  version
`)
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", ":8443", "listen address")
	dataDir := fs.String("data", "/app/pgforge/data", "state directory (SQLite, CA, bundles)")
	compatPath := fs.String("compat", "/app/pgforge/config/compat.yaml", "compat.yaml path")
	catalogDir := fs.String("catalog", "/app/pgforge/config/catalog", "directory of pg<major>.json catalogs")
	tlsCert := fs.String("tls-cert", "", "TLS certificate (default: issued from the internal CA)")
	tlsKey := fs.String("tls-key", "", "TLS key")
	certRenewEvery := fs.Duration("cert-renew-interval", 6*time.Hour, "how often certificates are checked; due ones (past two thirds of their life) are renewed in the maintenance window (0 disables)")
	driftEvery := fs.Duration("drift-interval", 5*time.Minute, "how often every cluster is checked for configuration drift (0 disables)")
	cbf := ctlBackupFlags(fs)
	unsealFile := fs.String("unseal-passphrase-file", "", "passphrase of sealed keys (default $PGFORGE_UNSEAL_PASSPHRASE; without either, a sealed controller waits for an unseal in the panel)")
	gitopsRepo := fs.String("gitops-repo", "", "poll the cluster.yaml files of this local git repository (bare or a checkout; never fetched from a remote)")
	gitopsRef := fs.String("gitops-ref", "main", "branch, tag or commit the poller reads")
	gitopsEvery := fs.Duration("gitops-interval", time.Minute, "how often the git repository is checked")
	gitopsStore := fs.Bool("gitops-store", false, "store the new versions of a clean commit as user gitops (default: plan only); rollouts stay manual")
	var ae auditExportFlags
	ae.register(fs)
	bundleKeys := fs.String("bundle-keys", "", "comma-separated trusted bundle signing keys (default DATA/bundle-keys/*.pub)")
	registryURL := fs.String("registry-url", "http://registry:5000", "the internal registry behind the gateway, on the controller host (empty disables pushing)")
	packages := fs.String("packages", "", "directory with the bundle's offline host packages (the first setup installs them on new servers)")
	registryUser := fs.String("registry-user", "", "registry user for pushes")
	registryPass := fs.String("registry-password-file", "", "file with the registry password")
	addressFile := fs.String("address-file", "", "file with this server's address, then other names of the panel (written by the setup service of deploy/docker): the registry gateway listens on that address and the panel's certificate names all of them")
	var rg registryGatewayFlags
	rg.register(fs)
	standbyEvery := fs.Duration("standby-interval", 5*time.Minute, "on a standby controller: how often the active controller's state is pulled")
	mirrorEvery := fs.Duration("registry-mirror-interval", time.Hour, "on a standby controller: how often the registry is mirrored (0 disables)")
	fs.Parse(args)

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	// A backup that was uploaded in the panel of a new controller.
	if old, err := ctlbackup.FinishRestore(*dataDir, time.Now()); err != nil {
		return fmt.Errorf("finish the restore: %w", err)
	} else if old != "" {
		log.Warn("the controller backup is in place", "previous_state", old)
	}
	role, err := ctlha.LoadRole(*dataDir)
	if err != nil {
		return err
	}
	if role.Role == ctlha.RoleStandby {
		return runStandby(*dataDir, *standbyEvery, *mirrorEvery, log)
	}
	cf, err := compat.Load(*compatPath)
	if err != nil {
		return err
	}
	cats := map[int]*catalog.Catalog{}
	if m, _ := filepath.Glob(filepath.Join(*catalogDir, "pg*.json")); len(m) > 0 {
		for _, p := range m {
			c, err := catalog.Load(p)
			if err != nil {
				return fmt.Errorf("catalog %s: %w", p, err)
			}
			cats[c.PGMajor] = c
		}
	}

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return err
	}
	if c, err := store.CopyBeforeUpdate(context.Background(), *dataDir, version.Version, time.Now()); err != nil {
		return err
	} else if c != nil {
		log.Info("another version used this state; the database was copied first (way back: pgforge undo-update)", "previous", c.Version, "version", version.Version, "copy", c.Path)
	}
	ip, names, err := serverAddress(*addressFile)
	if err != nil {
		return err
	}
	rg.listen = onAddress(rg.listen, ip)
	token, err := bootstrapToken(*dataDir, log)
	if err != nil {
		return err
	}
	cert, key, err := serverCert(*dataDir, *tlsCert, *tlsKey, append(names, split(os.Getenv("PGFORGE_PANEL_HOSTS"))...))
	if err != nil {
		return err
	}
	root, err := ca.Load(filepath.Join(*dataDir, "ca"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var running atomic.Pointer[controller.Server]
	build := func(st *store.Store) (http.Handler, error) {
		srv := &controller.Server{Store: st, Compat: cf, Catalogs: cats, Token: token, Version: version.Version, Log: log, CA: root,
			Connect: (&orchestrator.Connector{CA: root}).Connect,
			ConnectRescue: func(c *spec.Cluster) (*orchestrator.Conn, error) {
				return orchestrator.ConnectRescue(c, root)
			},
			ServedCert: servedCert, OperatorCheck: true}
		srv.Restart = stop // docker starts it again
		running.Store(srv)
		render.SameController = srv.SameController
		if *gitopsRepo != "" {
			srv.GitOps = &controller.GitOpsConfig{Repo: *gitopsRepo, Ref: *gitopsRef, Interval: *gitopsEvery, Store: *gitopsStore}
		}
		var err error
		if srv.CtlBackup, err = cbf.scheduler(st, *dataDir, filepath.Dir(*compatPath), srv, log); err != nil {
			return nil, err
		}
		if srv.AuditExport, err = ae.shipper(st, log); err != nil {
			return nil, err
		}
		if srv.Bundles, err = bundleStore(*dataDir, *bundleKeys, *registryURL, *registryUser, *registryPass, root); err != nil {
			return nil, err
		}
		srv.RegistryDataDir = cbf.registry // also the disk usage metric
		srv.Packages = *packages
		gw, err := rg.server(*dataDir, *registryURL, srv, log)
		if err != nil {
			return nil, err
		}
		if gw != nil {
			go func() {
				<-ctx.Done()
				sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_ = gw.Shutdown(sctx)
			}()
			go func() {
				log.Info("registry gateway listening", "addr", gw.Addr, "backend", *registryURL)
				if err := gw.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Error("registry gateway stopped", "err", err)
					stop()
				}
			}()
		}
		if err := ctlha.RecordPromotion(ctx, *dataDir, st); err != nil {
			log.Warn("the promotion of this controller is not in the audit log", "err", err)
		}
		if srv.HA, err = controller.NewControllerHA(*dataDir, filepath.Dir(*compatPath), cbf.registry); err != nil {
			return nil, err
		}
		if role.Hold != "" && srv.HA.Writable() {
			if err := srv.HoldOperations(ctx, role.Hold); err != nil {
				return nil, fmt.Errorf("hold the unfinished operations of the restored state: %w", err)
			}
			if err := ctlha.Held(*dataDir); err != nil {
				return nil, err
			}
		}
		if err := st.StrictAudit(ctx); err != nil {
			log.Error("audit log", "err", err)
		}
		if err := srv.CloseInterruptedJobs(ctx, role.Hold != ""); err != nil {
			log.Error("could not close the jobs of the previous run", "err", err)
		}
		// Jobs that change anything stop when this controller is fenced (a
		// standby was promoted); the API then refuses every change.
		wctx, fence := context.WithCancel(ctx)
		srv.HA.OnFence = func() {
			fence()
			go srv.EndJobs(errors.New("another controller has taken over"), 0)
		}
		agent.SetControllerEpoch(role.Epoch, srv.AgentFenced)
		if !srv.HA.Writable() {
			fence()
			log.Warn("this controller is fenced: read-only, no background jobs", "superseded_by_epoch", role.FencedBy, "since", role.FencedAt)
		}
		go srv.DriftLoop(wctx, *driftEvery)
		go srv.SchedulerLoop(wctx, 30*time.Second)
		go srv.LateLoop(wctx, 30*time.Second)
		if v := os.Getenv(ca.LabLeafValidityEnv); v != "" {
			log.Warn("lab setting: new leaf certificates are short-lived", ca.LabLeafValidityEnv, v, "validity", ca.DefaultLeafValidity().String())
		}
		go srv.CertRenewLoop(wctx, *certRenewEvery)
		go srv.MigrationLoop(wctx, 30*time.Second)
		go srv.MoveLoop(wctx, 30*time.Second)
		go srv.SupersededLoop(wctx, 30*time.Second)
		go srv.SiteSwitchLoop(wctx, 15*time.Second)
		go srv.InPlaceLoop(wctx, 30*time.Second)
		go srv.UpgradeLoop(wctx, 30*time.Second)
		go srv.DirectBackupLoop(wctx, 5*time.Minute)
		go srv.ReadinessLoop(wctx, *driftEvery+time.Minute, 15*time.Minute)
		go srv.ProbeLoop(wctx, 15*time.Second)
		go srv.VaultSyncLoop(wctx, cbf.stateSync)
		go srv.ExtensionImageLoop(wctx, cbf.stateSync)
		if srv.CtlBackup != nil && cbf.at != "off" {
			go srv.CtlBackup.Loop(wctx)
		}
		go srv.CorrelateLoop(wctx, time.Minute)
		go srv.AnnounceLoop(wctx, 5*time.Minute)
		go srv.GitOpsLoop(wctx)
		go srv.AuditExport.Run(ctx)
		return srv.Handler(), nil
	}
	var handler http.Handler
	st, err := openStore(*dataDir, *unsealFile)
	switch {
	case err == nil:
		defer st.Close()
		if handler, err = build(st); err != nil {
			return err
		}
	case errors.Is(err, store.ErrSealed):
		log.Warn("the master key is sealed: enter the passphrase in the panel or POST /api/v1/unseal")
		handler = &controller.UnsealGate{Dir: *dataDir, Log: log, Open: build}
	default:
		return err
	}
	hs := &http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, ConnContext: controller.ConnContext}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()
	log.Info("pgforge controller listening", "addr", *listen, "version", version.Version, "catalogs", len(cats))
	if err := hs.ListenAndServeTLS(cert, key); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	if srv := running.Load(); srv != nil { // docker gives the process 10 seconds
		srv.EndJobs(errors.New("the controller is stopping"), 6*time.Second)
	}
	return nil
}

// bootstrapToken creates the one-time admin token on first start (plan §1b.3)
// and prints it once; afterwards only its presence on disk is used.
func bootstrapToken(dir string, log *slog.Logger) (string, error) {
	p := filepath.Join(dir, "admin.token")
	if b, err := os.ReadFile(p); err == nil {
		return strings.TrimSpace(string(b)), nil
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(b)
	if err := os.WriteFile(p, []byte(tok+"\n"), 0o600); err != nil {
		return "", err
	}
	log.Warn("generated bootstrap admin token; store it safely", "file", p)
	fmt.Fprintf(os.Stderr, "\n  PGForge admin token: %s\n\n", tok)
	return tok, nil
}

// serverCert returns explicit cert/key paths, or issues a panel certificate
// from the internal CA (created on first start) under dir/ca.
func serverCert(dir, cert, key string, hosts []string) (string, string, error) {
	if cert != "" && key != "" {
		return cert, key, nil
	}
	host, _ := os.Hostname()
	req := ca.Request{CommonName: "pgforge-panel", DNSNames: []string{host, "localhost"}, IPs: []string{"127.0.0.1"}, Usage: ca.Server}
	// In a container the host name is the container's: the addresses that
	// people open come from the installer (deploy/install.sh, deploy/docker).
	for _, h := range hosts {
		if net.ParseIP(h) != nil {
			req.IPs = append(req.IPs, h)
		} else {
			req.DNSNames = append(req.DNSNames, h)
		}
	}
	return issuedCert(dir, "panel", req)
}

// issuedCert keeps dir/ca/NAME.crt and NAME.key issued from the internal CA
// (created on first start) and renews them 30 days before they expire or
// when a requested address is missing.
func issuedCert(dir, name string, req ca.Request) (string, string, error) {
	caDir := filepath.Join(dir, "ca")
	root, err := ca.Load(caDir)
	if err != nil {
		if root, err = ca.New("PGForge Internal CA"); err != nil {
			return "", "", err
		}
		if err := root.Save(caDir); err != nil {
			return "", "", err
		}
	}
	cert, key := filepath.Join(caDir, name+".crt"), filepath.Join(caDir, name+".key")
	if b, err := os.ReadFile(cert); err == nil {
		if soon, _, _ := ca.ExpiresWithin(b, 30*24*time.Hour); !soon && covers(b, req) {
			return cert, key, nil
		}
	}
	if req.Validity == 0 {
		req.Validity = ca.LeafValidity // not shortened by the lab setting
	}
	leaf, err := root.Issue(req)
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(cert, leaf.CertPEM, 0o644); err != nil {
		return "", "", err
	}
	return cert, key, os.WriteFile(key, leaf.KeyPEM, 0o600)
}

// covers reports whether the certificate is valid for every address of req.
// The host name is left out: a container gets a new one each time.
func covers(certPEM []byte, req ca.Request) bool {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return false
	}
	crt, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return false
	}
	host, _ := os.Hostname()
	for _, n := range append(append([]string{}, req.IPs...), req.DNSNames...) {
		if n != host && crt.VerifyHostname(n) != nil {
			return false
		}
	}
	return true
}

func loadSpec(path string) (*spec.Cluster, error) {
	if path == "" {
		return nil, errors.New("-f spec.yaml is required")
	}
	return spec.Load(path)
}

func cmdValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	f := fs.String("f", "", "cluster spec")
	asJSON := fs.Bool("json", false, "JSON output")
	fs.Parse(args)
	c, err := loadSpec(*f)
	if err != nil {
		return err
	}
	findings := c.Validate()
	var issues []tune.Issue
	params, perr := render.ClusterParameters(c)
	if perr == nil {
		issues = sizing.Validate(c, params)
	} else {
		findings = append(findings, spec.Finding{Severity: spec.Blocker, Rule: "parameters", Message: perr.Error()})
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"findings": findings, "params": issues})
	}
	blocked := spec.Blocked(findings)
	for _, x := range findings {
		fmt.Println(x)
	}
	for _, i := range issues {
		fmt.Printf("[%s] param %s: %s\n", i.Level, i.Param, i.Message)
		if i.Level == tune.Blocker {
			blocked = true
		}
	}
	if blocked {
		return errors.New("spec has blockers")
	}
	fmt.Println("spec is valid")
	return nil
}

func cmdRender(args []string) error {
	fs := flag.NewFlagSet("render", flag.ExitOnError)
	f := fs.String("f", "", "cluster spec")
	out := fs.String("o", "rendered", "output directory (one subdirectory per server)")
	only := fs.String("server", "", "render only this server")
	fs.Parse(args)
	c, err := loadSpec(*f)
	if err != nil {
		return err
	}
	if fs := c.Validate(); spec.Blocked(fs) {
		for _, x := range fs {
			fmt.Fprintln(os.Stderr, x)
		}
		return errors.New("spec has blockers; fix them before rendering")
	}
	all, err := render.Cluster(c)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(all))
	for n := range all {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if *only != "" && n != *only {
			continue
		}
		for _, fl := range all[n] {
			p := filepath.Join(*out, n, filepath.FromSlash(fl.Path))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(p, fl.Content, fl.Mode.Perm()|0o200); err != nil {
				return err
			}
			fmt.Printf("%-12s %04o %4d:%-4d %s\n", n, fl.Mode, fl.UID, fl.GID, fl.Path)
		}
	}
	return nil
}

func cmdStandards(args []string) error {
	fs := flag.NewFlagSet("standards", flag.ExitOnError)
	f := fs.String("f", "", "cluster spec")
	out := fs.String("o", "standards", "output directory (one subdirectory per server)")
	only := fs.String("server", "", "render only this server")
	rhel := fs.Bool("rhel", false, "servers are RHEL family")
	selinux := fs.Bool("selinux", false, "SELinux is enforcing")
	fs.Parse(args)
	c, err := loadSpec(*f)
	if err != nil {
		return err
	}
	for _, s := range c.Servers {
		if *only != "" && s.Name != *only {
			continue
		}
		h := standards.Host{Server: s, RHEL: *rhel, SELinux: *selinux}
		files, k, err := standards.Files(c, h)
		if err != nil {
			return err
		}
		for _, fl := range files {
			p := filepath.Join(*out, s.Name, filepath.FromSlash(fl.Path))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(p, fl.Content, fl.Mode.Perm()); err != nil {
				return err
			}
		}
		if err := os.WriteFile(filepath.Join(*out, s.Name, "apply.sh"), []byte(standards.ApplyScript(c, h)), 0o755); err != nil {
			return err
		}
		fmt.Printf("%-12s %d files + apply.sh  hugepages=%d overcommit_memory=%d ratio=%d\n", s.Name, len(files), k.NrHugepages, k.OvercommitMemory, k.OvercommitRatio)
	}
	return nil
}

func cmdTune(args []string) error {
	fs := flag.NewFlagSet("tune", flag.ExitOnError)
	ram := fs.Int("ram-mb", 0, "RAM of the smallest promotable DB node in MB")
	fs.Parse(args)
	if *ram <= 0 {
		return errors.New("-ram-mb is required")
	}
	p := tune.Starting(*ram)
	keys := make([]string, 0, len(p))
	for k := range p {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("%-36s %s\n", k, p[k])
	}
	e, err := tune.EstimateMemory(p, *ram)
	if err != nil {
		return err
	}
	fmt.Printf("\nworst-case memory: %s of %s (%.0f%%, %s)\n", tune.HumanBytes(e.Total), tune.HumanBytes(e.RAM), e.Ratio*100, e.Level)
	return nil
}

func cmdCompat(args []string) error {
	if len(args) == 0 || args[0] != "check" {
		return errors.New("usage: pgforge compat check [-f compat.yaml] [-pg 18] [-os ID -os-version V -arch A]")
	}
	fs := flag.NewFlagSet("compat check", flag.ExitOnError)
	f := fs.String("f", "compat.yaml", "compat.yaml")
	pg := fs.Int("pg", 18, "PostgreSQL major")
	osID := fs.String("os", "", "os-release ID (rhel, rocky, alma, ubuntu)")
	osVer := fs.String("os-version", "", "os-release VERSION_ID")
	arch := fs.String("arch", "x86_64", "CPU architecture")
	fs.Parse(args[1:])
	cf, err := compat.Load(*f)
	if err != nil {
		return err
	}
	row, ok := cf.Find(*pg)
	if !ok {
		return fmt.Errorf("PostgreSQL %d is not in %s", *pg, *f)
	}
	fmt.Printf("%s: %s ok (row %s: PG %s, TimescaleDB %s, PostGIS %s, Patroni %s)\n", *f, cf.Release, row.ID, row.Postgres, row.TimescaleDB, row.PostGIS, row.Patroni)
	if *osID != "" {
		r := cf.CheckHost(row, *osID, *osVer, *arch)
		if !r.Supported {
			return errors.New(r.Reason)
		}
		fmt.Printf("host %s %s %s: supported\n", *osID, *osVer, *arch)
	}
	return nil
}

func cmdCA(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: pgforge ca init|issue ...")
	}
	switch args[0] {
	case "init":
		fs := flag.NewFlagSet("ca init", flag.ExitOnError)
		dir := fs.String("dir", "ca", "CA directory")
		cn := fs.String("cn", "PGForge Internal CA", "CA common name")
		fs.Parse(args[1:])
		if _, err := os.Stat(filepath.Join(*dir, "ca.key")); err == nil {
			return fmt.Errorf("%s already contains a CA", *dir)
		}
		root, err := ca.New(*cn)
		if err != nil {
			return err
		}
		if err := root.Save(*dir); err != nil {
			return err
		}
		fmt.Printf("CA created in %s (valid until %s)\n", *dir, root.Cert.NotAfter.Format(time.DateOnly))
		return nil
	case "issue":
		fs := flag.NewFlagSet("ca issue", flag.ExitOnError)
		dir := fs.String("dir", "ca", "CA directory")
		cn := fs.String("cn", "", "certificate common name")
		ips := fs.String("ip", "", "comma-separated IP SANs")
		dns := fs.String("dns", "", "comma-separated DNS SANs")
		usage := fs.String("usage", "both", "server, client or both")
		out := fs.String("out", "", "output prefix (writes PREFIX.crt and PREFIX.key)")
		fs.Parse(args[1:])
		root, err := ca.Load(*dir)
		if err != nil {
			return err
		}
		u := map[string]ca.Usage{"server": ca.Server, "client": ca.Client, "both": ca.ServerClient}[*usage]
		if u == 0 {
			return fmt.Errorf("invalid -usage %q", *usage)
		}
		leaf, err := root.Issue(ca.Request{CommonName: *cn, IPs: split(*ips), DNSNames: split(*dns), Usage: u})
		if err != nil {
			return err
		}
		if *out == "" {
			*out = *cn
		}
		if err := os.WriteFile(*out+".crt", leaf.CertPEM, 0o644); err != nil {
			return err
		}
		if err := os.WriteFile(*out+".key", leaf.KeyPEM, 0o600); err != nil {
			return err
		}
		fmt.Printf("issued %s.crt (CN=%s, until %s)\n", *out, *cn, leaf.Cert.NotAfter.Format(time.DateOnly))
		return nil
	}
	return fmt.Errorf("unknown ca command %q", args[0])
}

func split(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x != "" {
			out = append(out, x)
		}
	}
	return out
}

// servedCert reads the certificate that a TLS service presents. Nothing is
// sent over the connection, so an expired or foreign one is not refused.
func servedCert(ctx context.Context, addr string) (*x509.Certificate, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var leaf *x509.Certificate
	d := tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true, // #nosec G402 -- only its dates are read
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) (err error) {
			leaf, err = x509.ParseCertificate(raw[0])
			return err
		}}}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err == nil {
		_ = conn.Close()
	}
	if leaf != nil { // a service that asks for a client certificate ends the handshake later
		return leaf, nil
	}
	return nil, err
}
